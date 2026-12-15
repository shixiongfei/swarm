/*
 * tcpclient.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { connect as netConnect } from "node:net";
import { SwarmError } from "./errors.ts";
import { Client } from "./client.ts";
import type { ClientOptions } from "./client.ts";
import type { Epoch } from "./epoch.ts";
import type { Socket } from "node:net";

export class TcpClient extends Client<Socket> {
  private readonly binding: { host: string; port: number };

  constructor(
    host: string,
    port: number,
    epoch: Epoch,
    options: ClientOptions = {},
  ) {
    super(epoch, options);

    this.binding = { host, port };
  }

  get connected() {
    return this.socket !== undefined && this.socket.readyState === "open";
  }

  protected open() {
    return new Promise<void>((resolve, reject) => {
      const socket = netConnect(this.binding);

      this.socket = socket;

      const onError = (error: Error) => {
        this.clearSocket(socket);
        socket.destroy();

        reject(
          this.isClosed
            ? new SwarmError("rejected", "CLOSED", "client is closed", false)
            : new SwarmError("failed", "FAILED", error.message),
        );
      };

      const onClose = () => {
        this.clearSocket(socket);

        reject(
          this.isClosed
            ? new SwarmError("rejected", "CLOSED", "client is closed", false)
            : new SwarmError(
                "failed",
                "FAILED",
                "connection closed before connect",
              ),
        );
      };

      socket.once("error", onError);
      socket.once("close", onClose);
      socket.once("connect", () => {
        socket.off("error", onError);
        socket.off("close", onClose);

        socket.on("error", () => socket.destroy());

        socket.once("close", () => this.markOffline(socket));

        this.markOnline(socket);
        resolve();
      });
    });
  }

  protected destroy(socket: Socket) {
    if (socket.writableEnded) {
      return;
    }

    socket.destroy();
  }

  private clearSocket(socket: Socket) {
    if (this.socket === socket) {
      this.socket = undefined;
    }
  }
}
