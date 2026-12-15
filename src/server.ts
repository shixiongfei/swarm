/*
 * server.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { eventlite } from "eventlite.js";
import { rethrowAsync } from "./events.ts";
import type { Epoch } from "./epoch.ts";

export type ServerEvents<S = any> = {
  online: (socket: S, remoteAddress?: string) => void;
  offline: (socket: S) => void;
  error: (error: Error) => void;
};

export abstract class Server<S = any> {
  readonly events = eventlite<ServerEvents<S>>({
    allowDuplicate: true,
    isolate: { onError: rethrowAsync },
  });

  private readonly sockets = new Set<S>();
  private readonly epoch: Epoch;

  constructor(epoch: Epoch) {
    this.epoch = epoch;
  }

  get size() {
    return this.sockets.size;
  }

  get connections(): readonly S[] {
    return Array.from(this.sockets);
  }

  protected get isClosed() {
    return !this.epoch.live;
  }

  abstract get host(): string;
  abstract get port(): number;

  abstract listen(): Promise<this>;

  close() {
    if (this.epoch.ended) {
      return;
    }

    this.epoch.abort();
    this.stop();

    for (const socket of this.sockets) {
      if (!this.isClosing(socket)) {
        this.destroy(socket);
      }

      this.events.emit("offline", socket);
    }

    this.sockets.clear();
  }

  protected isClosing(_socket: S): boolean {
    return false;
  }

  protected accept(socket: S, remoteAddress?: string) {
    if (!this.epoch.live) {
      this.destroy(socket);
      return;
    }

    this.sockets.add(socket);
    this.events.emit("online", socket, remoteAddress);
  }

  protected drop(socket: S) {
    if (!this.sockets.delete(socket)) {
      return;
    }

    this.events.emit("offline", socket);
  }

  protected abstract stop(): void;
  protected abstract destroy(socket: S): void;
}
