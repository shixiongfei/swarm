/*
 * tcpserver.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { createServer } from "node:net";
import { decode } from "./codec.ts";
import { SwarmError } from "./errors.ts";
import { frameHeaderSize, frameLength } from "./frame.ts";
import { isObject } from "./object.ts";
import { Server } from "./server.ts";
import type { Server as NetServer, Socket } from "node:net";
import type { Epoch } from "./epoch.ts";
import type { Envelope } from "./envelope.ts";

export type TcpServerOptions = {
  backlog?: number;
  listener?: {
    server: NetServer;
    cluster: string;
    handshakeTimeout: number;
    join: (socket: Socket, first: Envelope) => void;
  };
};

type Router = {
  readonly routes: Map<string, NonNullable<TcpServerOptions["listener"]>>;
  readonly handshakeTimeout: number;
  readonly onConnection: (socket: Socket) => void;
};

const routers = new WeakMap<NetServer, Router>();

const maxHandshakeSize = 64 * 1024;

function dispatch(router: Router, socket: Socket) {
  const buffer = new Uint8Array(maxHandshakeSize);
  let filled = 0;
  let timer: ReturnType<typeof setTimeout> | undefined;

  const finish = () => {
    if (timer !== undefined) {
      clearTimeout(timer);
    }

    socket.off("data", onData);
    socket.off("error", onError);
    socket.off("close", onClose);
  };

  const abort = () => {
    finish();
    socket.destroy();
  };

  const onError = () => abort();
  const onClose = () => finish();

  const onData = (chunk: Uint8Array) => {
    if (filled + chunk.byteLength > buffer.byteLength) {
      abort();
      return;
    }

    buffer.set(chunk, filled);
    filled += chunk.byteLength;

    if (filled < frameHeaderSize) {
      return;
    }

    const length = frameLength(buffer);

    if (length > buffer.byteLength - frameHeaderSize) {
      abort();
      return;
    }

    if (filled < frameHeaderSize + length) {
      return;
    }

    finish();

    if (filled > frameHeaderSize + length) {
      socket.destroy();
      return;
    }

    const message = decode(buffer.subarray(frameHeaderSize, filled));

    if (
      message === undefined ||
      (message.t !== "hello" && message.t !== "accept")
    ) {
      socket.destroy();
      return;
    }

    const route = router.routes.get(message.cluster);

    if (route === undefined) {
      socket.destroy();
      return;
    }

    route.join(socket, message);
  };

  socket.on("data", onData);
  socket.on("error", onError);
  socket.on("close", onClose);

  if (router.handshakeTimeout > 0) {
    timer = setTimeout(abort, router.handshakeTimeout);
  }
}

export class TcpServer extends Server<Socket> {
  private readonly binding: { host: string; port: number };
  private readonly backlog: number | undefined;
  private readonly listener: TcpServerOptions["listener"];
  private readonly server: NetServer;

  constructor(
    host: string,
    port: number,
    epoch: Epoch,
    options?: TcpServerOptions,
  ) {
    super(epoch);

    const listener = options?.listener;

    this.binding = { host, port };
    this.backlog = options?.backlog;
    this.listener = listener;
    this.server =
      listener !== undefined
        ? listener.server
        : createServer((socket) => this.onSocket(socket));

    if (listener === undefined) {
      return;
    }

    let router = routers.get(this.server);

    if (router === undefined) {
      if (this.server.listenerCount("connection") > 0) {
        throw new SwarmError(
          "rejected",
          "REJECTED",
          "tcp server already has connection listeners",
        );
      }

      const created: Router = {
        routes: new Map(),
        handshakeTimeout: listener.handshakeTimeout,
        onConnection: (socket) => dispatch(created, socket),
      };

      routers.set(this.server, created);
      this.server.on("connection", created.onConnection);
      router = created;
    } else if (router.handshakeTimeout !== listener.handshakeTimeout) {
      throw new SwarmError(
        "rejected",
        "REJECTED",
        "handshake timeout must match the shared server",
      );
    }

    if (router.routes.has(listener.cluster)) {
      throw new SwarmError(
        "rejected",
        "REJECTED",
        "cluster is already listening on this port",
      );
    }

    router.routes.set(listener.cluster, listener);
  }

  get host() {
    const address = this.server.address();
    return isObject(address) ? address.address : this.binding.host;
  }

  get port() {
    const address = this.server.address();
    return isObject(address) ? address.port : this.binding.port;
  }

  async listen() {
    if (this.isClosed) {
      throw new SwarmError("rejected", "CLOSED", "tcp server is closed", false);
    }

    if (this.server.listening) {
      return this;
    }

    if (this.listener !== undefined) {
      throw new SwarmError(
        "rejected",
        "REJECTED",
        "tcp server is not listening",
      );
    }

    await new Promise<void>((resolve, reject) => {
      const onError = (error: Error) => {
        reject(new SwarmError("failed", "FAILED", error.message));
      };

      this.server.once("error", onError);
      this.server.listen(
        {
          host: this.binding.host,
          port: this.binding.port,
          backlog: this.backlog,
        },
        () => {
          this.server.off("error", onError);
          resolve();
        },
      );
    });

    if (this.isClosed) {
      this.server.close();
      throw new SwarmError("rejected", "CLOSED", "tcp server is closed", false);
    }

    this.server.on("error", (error) => this.events.emit("error", error));
    return this;
  }

  protected stop() {
    const listener = this.listener;

    if (listener === undefined) {
      if (this.server.listening) {
        this.server.close();
      }

      return;
    }

    const router = routers.get(this.server);

    if (router === undefined) {
      return;
    }

    router.routes.delete(listener.cluster);

    if (router.routes.size === 0) {
      this.server.off("connection", router.onConnection);
      routers.delete(this.server);
    }
  }

  protected destroy(socket: Socket) {
    if (socket.writableEnded) {
      return;
    }

    socket.destroy();
  }

  private onSocket(socket: Socket) {
    socket.on("error", () => socket.destroy());
    socket.once("close", () => this.drop(socket));

    this.accept(socket);
  }
}
