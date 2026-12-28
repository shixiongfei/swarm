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
import { isLoopback, parseUrl } from "./address.ts";
import { LinkStream } from "./linkstream.ts";
import { LinkWs } from "./linkws.ts";
import type { Server as HttpServer } from "node:http";
import type { ServerOptions as HttpsServerOptions } from "node:https";
import type { Server as NetServer, Socket as NetSocket } from "node:net";
import type { Client } from "./client.ts";
import type { StreamTarget } from "./streamclient.ts";
import type { WsClientOptions, WsTlsOptions } from "./wsclient.ts";
import type { Server } from "./server.ts";
import type { Link } from "./link.ts";
import type { NodeLink } from "./nodelink.ts";
import type { Epoch } from "./epoch.ts";

export type WsListenOptions =
  | { backlog?: number; tls?: HttpsServerOptions; server?: never }
  | { server: HttpServer; tls?: never; backlog?: never };

export type TcpListenOptions =
  | { backlog?: number; server?: never }
  | { server: NetServer; backlog?: never };

export type ListenOptions =
  | {
      url?: string | URL;
      advertise?: string;
      ws?: WsListenOptions;
      tcp?: never;
    }
  | {
      url?: string | URL;
      advertise?: string;
      tcp?: TcpListenOptions;
      ws?: never;
    };

export type ConnectOptions = {
  url: string | URL;
  signal?: AbortSignal;
};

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

export type DialTarget = { url: string | URL } | { path: string };

export type TransportOptions = {
  nodeId: string;
  cluster: string;
  handshakeTimeout: number;
  dialTtl: number;
  connectTimeout: number;
  retryDelay: number;
  maxRetryDelay: number;
  link: (candidate: Candidate) => NodeLink;
  onError: (error: unknown) => void;
  tlsFor: (origin: string) => WsTlsOptions | undefined;
  epoch: Epoch;
};

export type Dial = {
  addr: string;
  auto: boolean;
  connects: number;
  expected?: string;
  client?: Client;
  nodeLink?: NodeLink;
  pending?: Promise<NodeLink>;
  timer?: ReturnType<typeof setTimeout>;
};

export class Transport {
  private readonly nodeId: string;
  private readonly cluster: string;
  private readonly handshakeTimeout: TransportOptions["handshakeTimeout"];
  private readonly dialTtl: TransportOptions["dialTtl"];
  private readonly connectTimeout: TransportOptions["connectTimeout"];
  private readonly retryDelay: TransportOptions["retryDelay"];
  private readonly maxRetryDelay: TransportOptions["maxRetryDelay"];
  private readonly link: TransportOptions["link"];
  private readonly onError: TransportOptions["onError"];
  private readonly tlsFor: TransportOptions["tlsFor"];
  private readonly epoch: Epoch;
  private readonly servers: Server[] = [];
  private readonly dials = new Map<string, Dial>();

  constructor(options: TransportOptions) {
    this.nodeId = options.nodeId;
    this.cluster = options.cluster;
    this.handshakeTimeout = options.handshakeTimeout;
    this.dialTtl = options.dialTtl;
    this.connectTimeout = options.connectTimeout;
    this.retryDelay = options.retryDelay;
    this.maxRetryDelay = options.maxRetryDelay;
    this.link = options.link;
    this.onError = options.onError;
    this.tlsFor = options.tlsFor;
    this.epoch = options.epoch;
  }

  has(addr: string) {
    return this.dials.has(addr);
  }

  ownerOf(addr: string): DialOwner | undefined {
    const record = this.dials.get(addr);

    if (record === undefined) {
      return undefined;
    }

    if (record.connects > 0) {
      return "connect";
    }

    return record.auto ? "auto" : undefined;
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
    const addr = parseUrl(url).address;
    const existing = this.dials.get(addr);

    if (existing !== undefined) {
      existing.connects += 1;
      this.cancelTimer(existing);

      try {
        if (existing.pending !== undefined) {
          return await withTimeout(existing.pending, {
            signal: options.signal,
          });
        }

        if (existing.client !== undefined) {
          await withTimeout(existing.client.connect(), {
            signal: options.signal,
          });

          return this.linkOf(existing);
        }
      } catch (error) {
        this.withdraw(existing);
        throw error;
      }
    }

    const { record, pending } = this.begin(addr, { url: addr }, "connect");

    try {
      return await withTimeout(pending, { signal: options.signal });
    } catch (error) {
      this.withdraw(record);
      throw error;
    }
  }

  dial(addr: string, expected?: string) {
    const key = parseUrl(addr).address;

    return this.dialAuto(key, { url: key }, expected);
  }

  dialPath(addr: string, target: string, expected?: string) {
    return this.dialAuto(addr, { path: target }, expected);
  }

  withdrawConnect(nodeLink: NodeLink) {
    if (nodeLink.addr === undefined) {
      return;
    }

    const record = this.dials.get(nodeLink.addr);

    if (record?.nodeLink !== nodeLink) {
      return;
    }

    this.withdraw(record);
  }

  keep(addr: string) {
    const record = this.dials.get(addr);

    if (record?.auto) {
      this.cancelTimer(record);
    }
  }

  heal(addr: string) {
    const record = this.dials.get(addr);

    if (!record?.auto) {
      return;
    }

    this.cancelTimer(record);
    record.timer = setTimeout(
      () => {
        record.timer = undefined;
        this.drop(record.addr, "auto");
      },
      Math.max(0, this.dialTtl),
    );
  }

  drop(addr: string | undefined, owner?: DialOwner) {
    if (addr === undefined) {
      return;
    }

    const record = this.dials.get(addr);

    if (record === undefined) {
      return;
    }

    if (owner !== undefined) {
      if (owner === "connect") {
        if (record.connects === 0) {
          return;
        }

        record.connects = 0;
      } else {
        if (!record.auto) {
          return;
        }

        record.auto = false;
        this.cancelTimer(record);
      }

      if (record.connects > 0 || record.auto) {
        if (record.auto) {
          this.heal(record.addr);
        }

        return;
      }
    }

    this.closeRecord(record);
  }

  release(nodeLink: NodeLink) {
    if (nodeLink.addr === undefined) {
      return;
    }

    const record = this.dials.get(nodeLink.addr);

    if (record?.nodeLink !== nodeLink) {
      return;
    }

    this.closeRecord(record);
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

  accept(socket: NetSocket) {
    const link = new LinkStream(
      socket,
      this.nodeId,
      this.epoch.child(),
      true,
      this.onError,
    );

    this.link({ link, inbound: true, managed: true });
  }

  async createClient(
    target: DialTarget,
    options: WsClientOptions | undefined,
    onLink: (link: Link) => void,
  ): Promise<Client> {
    if ("path" in target) {
      return await this.createStreamClient(
        { path: target.path },
        true,
        options,
        onLink,
      );
    }

    const { protocol, host, port } = parseUrl(target.url);

    if (protocol === "tcp:") {
      return await this.createStreamClient(
        { host, port },
        undefined,
        options,
        onLink,
      );
    }

    const { WsClient } = await import("./wsclient.ts");
    const client = new WsClient(target.url, this.epoch.child(), options);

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

  private async createStreamClient(
    binding: StreamTarget,
    local: boolean | undefined,
    options: WsClientOptions | undefined,
    onLink: (link: Link) => void,
  ) {
    const { StreamClient } = await import("./streamclient.ts");
    const client = new StreamClient(binding, this.epoch.child(), options);

    client.events.on("online", (socket) =>
      onLink(
        new LinkStream(
          socket,
          this.nodeId,
          this.epoch.child(),
          local,
          this.onError,
        ),
      ),
    );

    return client;
  }

  private dialAuto(addr: string, target: DialTarget, expected?: string) {
    const existing = this.dials.get(addr);

    if (existing !== undefined) {
      return existing;
    }

    return this.begin(addr, target, "auto", expected).record;
  }

  private begin(
    addr: string,
    target: DialTarget,
    owner: DialOwner,
    expected?: string,
  ) {
    const record: Dial = {
      addr,
      auto: owner === "auto",
      connects: owner === "connect" ? 1 : 0,
      expected,
    };
    const url = "url" in target ? parseUrl(target.url) : undefined;

    this.dials.set(addr, record);

    const clientOptions: WsClientOptions = {
      connectTimeout: this.connectTimeout,
      retryDelay: this.retryDelay,
      maxRetryDelay: this.maxRetryDelay,
      tls: url?.secure ? () => this.tlsFor(url.origin) : undefined,
    };
    const pending = this.dialOnce(record, target, clientOptions).finally(() => {
      record.pending = undefined;
    });

    record.pending = pending;
    void pending.catch(() => {});

    return { record, pending };
  }

  private async dialOnce(
    record: Dial,
    target: DialTarget,
    options: WsClientOptions,
  ): Promise<NodeLink> {
    let client: Client;

    try {
      client = await this.createClient(target, options, (link) => {
        let nodeLink: NodeLink;

        try {
          nodeLink = this.link({
            link,
            inbound: false,
            managed: true,
            addr: record.addr,
            expected: record.expected,
          });
        } catch (error) {
          this.closeRecord(record);
          throw error;
        }

        record.nodeLink = nodeLink;

        nodeLink.events.on("close", () => {
          if (record.nodeLink !== nodeLink) {
            return;
          }

          record.nodeLink = undefined;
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

    await client.connect();

    return this.linkOf(record);
  }

  private linkOf(record: Dial) {
    const nodeLink = record.nodeLink;

    if (nodeLink === undefined) {
      this.closeRecord(record);
      throw new SwarmError("failed", "REJECTED", "link is not established");
    }

    return nodeLink;
  }

  private withdraw(record: Dial) {
    if (this.dials.get(record.addr) !== record) {
      return;
    }

    record.connects -= 1;

    if (record.connects > 0) {
      return;
    }

    if (record.auto) {
      this.heal(record.addr);
    } else {
      this.closeRecord(record);
    }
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

  private closeRecord(record: Dial) {
    this.clear(record);

    if (record.client !== undefined) {
      record.client.close();
    }
  }

  private async createServer(options: ListenOptions): Promise<Server> {
    const url = options.url ?? listenUrl(options.tcp?.server);
    const { protocol, secure, host, port, path } = parseUrl(url);
    const ws = options.ws;
    const tls = ws?.tls;
    const server = ws?.server;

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

    if (options.tcp !== undefined) {
      throw new SwarmError(
        "rejected",
        "REJECTED",
        "ws listen does not support tcp",
      );
    }

    const { WsServer } = await import("./wsserver.ts");
    const wsServer = new WsServer(host, port, this.epoch.child(), {
      backlog: ws?.backlog,
      path,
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
