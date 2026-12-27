/*
 * wsclient.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { SwarmError } from "./errors.ts";
import { Client } from "./client.ts";
import type { ClientOptions } from "./client.ts";
import type { Epoch } from "./epoch.ts";

export type WsTlsOptions = {
  ca?: string | Buffer | Array<string | Buffer>;
  cert?: string | Buffer;
  key?: string | Buffer;
  passphrase?: string;
  rejectUnauthorized?: boolean;
  servername?: string;
};

export type WsClientOptions = ClientOptions & {
  tls?: WsTlsOptions | (() => WsTlsOptions | undefined);
};

export class WsClient extends Client<WebSocket> {
  private readonly url: string | URL;
  private readonly tls: WsClientOptions["tls"];

  constructor(url: string | URL, epoch: Epoch, options?: WsClientOptions) {
    super(epoch, options);

    if (options?.tls === undefined && typeof WebSocket === "undefined") {
      throw new SwarmError("failed", "FAILED", "websocket is unavailable");
    }

    this.url = url;
    this.tls = options?.tls;
  }

  protected async open() {
    let socket: WebSocket;
    const tls = typeof this.tls === "function" ? this.tls() : this.tls;

    if (tls === undefined) {
      if (typeof WebSocket === "undefined") {
        throw new SwarmError("failed", "FAILED", "websocket is unavailable");
      }

      socket = new WebSocket(this.url);
    } else {
      const tlsModule = await import("./wsclient.tls.ts");

      if (tlsModule.openTls === undefined) {
        throw new SwarmError(
          "rejected",
          "REJECTED",
          "tls is not supported in this environment",
        );
      }

      socket = await tlsModule.openTls(this.url, tls);
    }

    this.socket = socket;

    return new Promise<void>((resolve, reject) => {
      const cleanup = () => {
        socket.removeEventListener("error", onError);
        socket.removeEventListener("close", onClose);
        socket.removeEventListener("open", onOpen);
      };

      const onError = (event: unknown) => {
        cleanup();
        this.clearSocket(socket);

        reject(
          this.isClosed
            ? new SwarmError("rejected", "CLOSED", "client is closed", false)
            : new SwarmError("failed", "FAILED", errorMessage(event)),
        );
      };

      const onClose = () => {
        cleanup();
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

      const onOpen = () => {
        cleanup();

        socket.addEventListener("error", () => socket.close());

        socket.addEventListener("close", () => this.markOffline(socket));

        this.markOnline(socket);
        resolve();
      };

      socket.addEventListener("error", onError);
      socket.addEventListener("close", onClose);
      socket.addEventListener("open", onOpen);

      if (this.isClosed) {
        this.destroy(socket);
      }
    });
  }

  protected destroy(socket: WebSocket) {
    socket.close();
  }

  private clearSocket(socket: WebSocket) {
    if (this.socket === socket) {
      this.socket = undefined;
    }
  }
}

function errorMessage(event: unknown) {
  const message = (event as { message?: unknown }).message;
  return typeof message === "string" ? message : "socket error";
}
