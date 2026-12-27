/*
 * transport.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { SwarmError } from "./errors.ts";
import { cancelled, withTimeout } from "./timeout.ts";
import { isLoopback, normalizePath, parseUrl } from "./address.ts";
import { LinkStream } from "./linkstream.ts";
import { LinkWs } from "./linkws.ts";
import type { Server as NetServer, Socket as NetSocket } from "node:net";
import type { Client } from "./client.ts";
import type { WsClientOptions } from "./wsclient.ts";
import type { Server } from "./server.ts";
import type { Link } from "./link.ts";
import type { NodeLink } from "./nodelink.ts";
import type { WsServerOptions } from "./wsserver.ts";
import type { Epoch } from "./epoch.ts";

export type WsListenOptions = WsServerOptions;

export type TcpListenOptions = {
  backlog?: number;
  server?: NetServer;
};

export type ListenOptions = {
  url?: string | URL;
  advertise?: string | URL;
  ws?: WsListenOptions;
  tcp?: TcpListenOptions;
};

export type ConnectOptions = { url: string | URL } & WsClientOptions;

function listenUrl(server: NetServer | undefined) {
  if (server === undefined) {
    throw new SwarmError("rejected", "REJECTED", "listen url is required");
  }

  const address = server.address();

  if (address === null || typeof address === "string") {
    throw new SwarmError("rejected", "REJECTED", "tcp server is not listening");
  }

  const host =
    address.family === "IPv6" ? `[${address.address}]` : address.address;

  return `tcp://${host}:${address.port}`;
}

export type DialOwner = "connect" | "auto";

export type Candidate = {
  link: Link;
  inbound: boolean;
  managed: boolean;
  addr?: string;
  expected?: string;
};

export type TransportOptions = {
  nodeId: string;
  cluster: string;
  handshakeTimeout: number;
  dialTtl: number;
  link: (candidate: Candidate) => NodeLink | undefined;
  onError: (error: unknown) => void;
  epoch: Epoch;
};

export type Dial = {
  addr: string;
  owner: DialOwner;
  expected?: string;
  client?: Client;
  nodeLink?: NodeLink;
  pending?: Promise<NodeLink | undefined>;
  close?: () => void;
  timer?: ReturnType<typeof setTimeout>;
};

export class Transport {
  private readonly nodeId: string;
  private readonly cluster: string;
  private readonly handshakeTimeout: number;
  private readonly dialTtl: number;
  private readonly link: TransportOptions["link"];
  private readonly onError: TransportOptions["onError"];
  private readonly epoch: Epoch;
  private readonly servers: Server[] = [];
  private readonly dials = new Map<string, Dial>();

  constructor(options: TransportOptions) {
    this.nodeId = options.nodeId;
    this.cluster = options.cluster;
    this.handshakeTimeout = options.handshakeTimeout;
    this.dialTtl = options.dialTtl;
    this.link = options.link;
    this.onError = options.onError;
    this.epoch = options.epoch;
  }

  has(addr: string) {
    return this.dials.has(addr);
  }

  async open(options: ListenOptions) {
    if (!this.epoch.live) {
      throw new SwarmError("rejected", "CLOSED", "node is closed", false);
    }

    const server = await this.createServer(options);

    if (!this.epoch.live) {
      server.close();
      throw new SwarmError("rejected", "CLOSED", "node is closed", false);
    }

    this.servers.push(server);

    try {
      await server.listen();
    } catch (err) {
      this.close(server);
      throw err;
    }

    return server;
  }

  close(server: Server) {
    const index = this.servers.indexOf(server);

    if (index >= 0) {
      this.servers.splice(index, 1);
    }

    server.close();
  }

  async connect(options: ConnectOptions) {
    const { url } = options;
    const addr = String(url);
    const existing = this.dials.get(addr);

    if (existing !== undefined) {
      existing.owner = "connect";
      this.cancelTimer(existing);

      if (existing.pending !== undefined) {
        return await withTimeout(existing.pending, {
          signal: options.signal,
        });
      }

      if (existing.client !== undefined) {
        const client = existing.client;

        await client.connect();

        const link = existing.nodeLink;

        if (link !== undefined) {
          return link;
        }

        this.discard(existing, client);
      } else {
        this.clear(existing);
      }
    }

    return await this.begin(addr, url, options, "connect").pending;
  }

  dial(addr: string, expected?: string) {
    const existing = this.dials.get(addr);

    if (existing !== undefined) {
      return existing;
    }

    return this.begin(addr, addr, {}, "auto", expected).record;
  }

  keep(addr: string) {
    const record = this.dials.get(addr);

    if (record?.owner === "auto") {
      this.cancelTimer(record);
    }
  }

  heal(addr: string) {
    const record = this.dials.get(addr);

    if (record?.owner !== "auto") {
      return;
    }

    this.cancelTimer(record);
    record.timer = setTimeout(() => {
      record.timer = undefined;
      this.drop(addr, "auto");
    }, Math.max(0, this.dialTtl));
  }

  drop(addr: string | undefined, owner?: DialOwner) {
    if (addr === undefined) {
      return;
    }

    const record = this.dials.get(addr);

    if (record === undefined) {
      return;
    }

    if (owner !== undefined && record.owner !== owner) {
      return;
    }

    this.clear(record);

    if (record.client !== undefined) {
      record.client.close();
    } else {
      record.close?.();
    }
  }

  dispose() {
    this.epoch.abort();

    for (const addr of [...this.dials.keys()]) {
      this.drop(addr);
    }

    for (const server of this.servers) {
      server.close();
    }

    this.servers.length = 0;
  }

  stream(socket: NetSocket, inbound: boolean, addr?: string) {
    const link = new LinkStream(
      socket,
      this.nodeId,
      this.epoch.child(),
      true,
      this.onError,
    );
    const record =
      !inbound && addr !== undefined ? this.lease(addr, link) : undefined;
    let nodeLink: NodeLink | undefined;

    try {
      nodeLink = this.link({ link, inbound, managed: true, addr });
    } catch (error) {
      if (record !== undefined) {
        this.clear(record);
      }

      throw error;
    }

    if (record === undefined) {
      return;
    }

    if (nodeLink === undefined) {
      this.clear(record);
      link.close();
      return;
    }

    record.nodeLink = nodeLink;

    nodeLink.events.on("close", () => {
      if (record.nodeLink === nodeLink) {
        this.clear(record);
      }
    });
  }

  async createClient(
    url: string | URL,
    options: WsClientOptions | undefined,
    onLink: (link: Link) => void,
  ): Promise<Client> {
    const { protocol, host, port } = parseUrl(url);

    if (protocol === "tcp:") {
      const { TcpClient } = await import("./tcpclient.ts");
      const client = new TcpClient(host, port, this.epoch.child(), options);

      client.events.on("online", (socket) =>
        onLink(
          new LinkStream(
            socket,
            this.nodeId,
            this.epoch.child(),
            undefined,
            this.onError,
          ),
        ),
      );

      return client;
    }

    const { WsClient } = await import("./wsclient.ts");
    const client = new WsClient(url, this.epoch.child(), options);

    client.events.on("online", (socket) =>
      onLink(
        new LinkWs(
          socket,
          this.nodeId,
          this.epoch.child(),
          isLoopback(host),
          this.onError,
        ),
      ),
    );

    return client;
  }

  private begin(
    addr: string,
    url: string | URL,
    options: WsClientOptions,
    owner: DialOwner,
    expected?: string,
  ) {
    const record: Dial = { addr, owner, expected };

    this.dials.set(addr, record);

    const pending = this.dialOnce(record, url, options).finally(() => {
      record.pending = undefined;
    });

    record.pending = pending;
    void pending.catch(() => {});

    return { record, pending };
  }

  private async dialOnce(
    record: Dial,
    url: string | URL,
    options: WsClientOptions,
  ): Promise<NodeLink | undefined> {
    let client: Client;

    try {
      client = await this.createClient(url, options, (link) => {
        const nodeLink = this.link({
          link,
          inbound: false,
          managed: true,
          addr: record.addr,
          expected: record.expected,
        });

        if (nodeLink === undefined) {
          return;
        }

        record.nodeLink = nodeLink;

        nodeLink.events.on("close", () => {
          if (record.nodeLink === nodeLink) {
            record.nodeLink = undefined;
          }
        });
      });
    } catch (error) {
      this.clear(record);
      throw error;
    }

    if (!this.epoch.live) {
      client.close();
      this.clear(record);
      throw new SwarmError("rejected", "CLOSED", "node is closed", false);
    }

    if (this.dials.get(record.addr) !== record) {
      client.close();
      throw cancelled();
    }

    record.client = client;

    if (options.signal !== undefined) {
      options.signal.addEventListener(
        "abort",
        () => this.discard(record, client),
        { once: true },
      );
    }

    try {
      await client.connect();
    } catch (error) {
      if (options.reconnect === false || options.signal?.aborted) {
        this.discard(record, client);
      }

      throw error;
    }

    return record.nodeLink;
  }

  private lease(addr: string, link: Link): Dial {
    if (this.dials.has(addr)) {
      this.drop(addr);
    }

    const record: Dial = { addr, owner: "auto", close: () => link.close() };

    this.dials.set(addr, record);

    return record;
  }

  private cancelTimer(record: Dial) {
    if (record.timer !== undefined) {
      clearTimeout(record.timer);
      record.timer = undefined;
    }
  }

  private clear(record: Dial) {
    if (this.dials.get(record.addr) === record) {
      this.dials.delete(record.addr);
    }

    this.cancelTimer(record);
  }

  private discard(record: Dial, client: Client) {
    this.clear(record);
    client.close();
  }

  private async createServer(options: ListenOptions): Promise<Server> {
    const url = options.url ?? listenUrl(options.tcp?.server);
    const { protocol, secure, host, port, path } = parseUrl(url);
    const ws = options.ws;
    const tls = ws?.tls;
    const server = ws?.server;
    const listenPath =
      ws !== undefined && ws.path !== undefined ? normalizePath(ws.path) : path;

    if (secure && server === undefined && tls === undefined) {
      throw new SwarmError(
        "rejected",
        "REJECTED",
        "wss listen requires tls options",
      );
    }

    if (protocol === "tcp:") {
      if (ws !== undefined) {
        throw new SwarmError(
          "rejected",
          "REJECTED",
          "tcp listen does not support http",
        );
      }

      const { TcpServer } = await import("./tcpserver.ts");
      const netServer = options.tcp?.server;
      const tcpServer = new TcpServer(host, port, this.epoch.child(), {
        backlog: options.tcp?.backlog,
        listener:
          netServer === undefined
            ? undefined
            : {
                server: netServer,
                cluster: this.cluster,
                handshakeTimeout: this.handshakeTimeout,
                join: (socket, first) => {
                  const link = new LinkStream(
                    socket,
                    this.nodeId,
                    this.epoch.child(),
                    undefined,
                    this.onError,
                  );

                  this.link({ link, inbound: true, managed: true });
                  link.events.emit("envelope", first);
                },
              },
      });

      tcpServer.events.on("online", (socket) => {
        this.link({
          link: new LinkStream(
            socket,
            this.nodeId,
            this.epoch.child(),
            undefined,
            this.onError,
          ),
          inbound: true,
          managed: true,
        });
      });
      tcpServer.events.on("error", (error) => this.onError(error));

      return tcpServer;
    }

    const { WsServer } = await import("./wsserver.ts");
    const wsServer = new WsServer(host, port, this.epoch.child(), {
      backlog: ws?.backlog,
      path: listenPath,
      server,
      tls,
    });

    wsServer.events.on("online", (socket, remoteAddress) => {
      this.link({
        link: new LinkWs(
          socket as unknown as WebSocket,
          this.nodeId,
          this.epoch.child(),
          isLoopback(remoteAddress),
          this.onError,
        ),
        inbound: true,
        managed: true,
      });
    });
    wsServer.events.on("error", (error) => this.onError(error));

    return wsServer;
  }
}
