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
import {
  isLoopback,
  normalizePath,
  parseUrl,
  parseUrlObject,
} from "./address.ts";
import { LinkStream } from "./linkstream.ts";
import { LinkWs } from "./linkws.ts";
import type { Server as NetServer } from "node:net";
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

export type TransportOptions = {
  nodeId: string;
  cluster: string;
  handshakeTimeout: number;
  join: (nodeLink: Link) => void;
  attach: (
    nodeLink: Link,
    expected?: string,
    addr?: string,
    auto?: boolean,
  ) => NodeLink | void;
  onError: (error: unknown) => void;
  epoch: Epoch;
  seeds?: Array<string | URL>;
};

type Seed = {
  key: string;
  label: string;
};

function readSeed(seed: string | URL): Seed {
  const url = parseUrlObject(seed);
  const key = String(seed);

  if (url.username === "" && url.password === "") {
    return { key, label: key };
  }

  return { key, label: `${url.protocol}//${url.host}${url.pathname}` };
}

type Dial = {
  addr: string;
  client?: Client;
  pending?: Promise<NodeLink | undefined>;
};

export class Transport {
  private readonly nodeId: string;
  private readonly cluster: string;
  private readonly handshakeTimeout: number;
  private readonly join: TransportOptions["join"];
  private readonly attach: TransportOptions["attach"];
  private readonly onError: TransportOptions["onError"];
  private readonly epoch: Epoch;
  private readonly servers: Server[] = [];
  private readonly attached = new Map<Client, NodeLink>();
  private readonly dials = new Map<string, Dial>();
  private readonly seedList: Seed[];

  constructor(options: TransportOptions) {
    this.nodeId = options.nodeId;
    this.cluster = options.cluster;
    this.handshakeTimeout = options.handshakeTimeout;
    this.join = options.join;
    this.attach = options.attach;
    this.onError = options.onError;
    this.epoch = options.epoch;
    this.seedList = (options.seeds ?? []).map(readSeed);
  }

  addSeed(seed: string | URL) {
    const parsed = readSeed(seed);

    if (!this.seedList.some((existing) => existing.key === parsed.key)) {
      this.seedList.push(parsed);
    }

    void this.dial(parsed.key);
  }

  removeSeed(seed: string | URL) {
    const target = String(seed);
    const index = this.seedList.findIndex(
      (existing) => existing.key === target,
    );

    if (index >= 0) {
      this.seedList.splice(index, 1);
      this.drop(target);
    }
  }

  listSeeds() {
    return this.seedList.map((seed) => seed.label);
  }

  discover() {
    for (const seed of this.seedList) {
      void this.dial(seed.key);
    }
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
      if (existing.pending !== undefined) {
        return await withTimeout(existing.pending, {
          signal: options.signal,
        });
      }

      if (existing.client !== undefined) {
        const client = existing.client;

        await client.connect();

        const link = this.attached.get(client);

        if (link !== undefined) {
          return link;
        }

        this.discard(existing, client);
      } else if (this.dials.get(addr) === existing) {
        this.dials.delete(addr);
      }
    }

    return await this.begin(addr, url, options);
  }

  async dial(addr: string, expected?: string) {
    if (this.dials.has(addr)) {
      return;
    }

    try {
      await this.begin(addr, addr, {}, expected);
    } catch {}
  }

  async createClient(
    url: string | URL,
    options: WsClientOptions = {},
    expected?: string,
  ): Promise<Client> {
    const { protocol, host, port } = parseUrl(url);

    if (protocol === "tcp:") {
      const { TcpClient } = await import("./tcpclient.ts");
      const client = new TcpClient(host, port, this.epoch.child(), options);

      client.events.on("online", (socket) => {
        this.remember(
          client,
          this.attach(
            new LinkStream(
              socket,
              this.nodeId,
              this.epoch.child(),
              undefined,
              this.onError,
            ),
            expected,
            String(url),
          ),
        );
      });

      return client;
    }

    const { WsClient } = await import("./wsclient.ts");
    const client = new WsClient(url, this.epoch.child(), options);

    client.events.on("online", (socket) => {
      this.remember(
        client,
        this.attach(
          new LinkWs(
            socket,
            this.nodeId,
            this.epoch.child(),
            isLoopback(host),
            this.onError,
          ),
          expected,
          String(url),
        ),
      );
    });

    return client;
  }

  drop(addr: string) {
    const record = this.dials.get(addr);

    if (record === undefined) {
      return;
    }

    this.dials.delete(addr);

    if (record.client === undefined) {
      return;
    }

    this.attached.delete(record.client);
    record.client.close();
  }

  dispose() {
    this.epoch.abort();

    for (const addr of [...this.dials.keys()]) {
      this.drop(addr);
    }

    this.attached.clear();

    for (const server of this.servers) {
      server.close();
    }

    this.servers.length = 0;
  }

  private begin(
    addr: string,
    url: string | URL,
    options: WsClientOptions,
    expected?: string,
  ): Promise<NodeLink | undefined> {
    const record: Dial = { addr };

    this.dials.set(addr, record);

    const pending = this.dialOnce(record, url, options, expected).finally(
      () => {
        record.pending = undefined;
      },
    );

    record.pending = pending;

    return pending;
  }

  private async dialOnce(
    record: Dial,
    url: string | URL,
    options: WsClientOptions,
    expected?: string,
  ): Promise<NodeLink | undefined> {
    let client: Client;

    try {
      client = await this.createClient(url, options, expected);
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

    return this.attached.get(client);
  }

  private clear(record: Dial) {
    if (this.dials.get(record.addr) === record) {
      this.dials.delete(record.addr);
    }
  }

  private discard(record: Dial, client: Client) {
    this.attached.delete(client);
    this.clear(record);
    client.close();
  }

  private remember(client: Client, nodeLink: NodeLink | void) {
    if (nodeLink === undefined) {
      return;
    }

    this.attached.set(client, nodeLink);

    nodeLink.events.on("close", () => {
      if (this.attached.get(client) === nodeLink) {
        this.attached.delete(client);
      }
    });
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

                  this.join(link);
                  link.events.emit("envelope", first);
                },
              },
      });

      tcpServer.events.on("online", (socket) => {
        this.join(
          new LinkStream(
            socket,
            this.nodeId,
            this.epoch.child(),
            undefined,
            this.onError,
          ),
        );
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
      this.join(
        new LinkWs(
          socket as unknown as WebSocket,
          this.nodeId,
          this.epoch.child(),
          isLoopback(remoteAddress),
          this.onError,
        ),
      );
    });
    wsServer.events.on("error", (error) => this.onError(error));

    return wsServer;
  }
}
