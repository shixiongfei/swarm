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
import { SwarmError } from "./errors.ts";
import { isObject } from "./object.ts";
import { Server } from "./server.ts";
import type { Socket } from "node:net";
import type { Epoch } from "./epoch.ts";

export class TcpServer extends Server<Socket> {
  private readonly binding: { host: string; port: number };
  private readonly backlog: number | undefined;
  private readonly server = createServer((socket) => this.onSocket(socket));

  constructor(host: string, port: number, epoch: Epoch, backlog?: number) {
    super(epoch);

    this.binding = { host, port };
    this.backlog = backlog;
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
    if (this.server.listening) {
      this.server.close();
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
