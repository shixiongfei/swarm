/*
 * linkport.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { Link } from "./link.ts";
import { SwarmError, messageOf } from "./errors.ts";
import { parseEnvelope } from "./envelope.ts";
import { isObject } from "./object.ts";
import type { Frame } from "./frame.ts";
import type { Epoch } from "./epoch.ts";

export type PortLike = {
  postMessage(message: unknown): void;
  addEventListener(
    type: "message",
    listener: (event: { data: unknown }) => void,
  ): void;
  addEventListener(type: "close", listener: () => void): void;
  removeEventListener(
    type: "message",
    listener: (event: { data: unknown }) => void,
  ): void;
  removeEventListener(type: "close", listener: () => void): void;
  start(): void;
  close(): void;
};

const linked = new WeakSet<PortLike>();

export class LinkPort extends Link {
  readonly transport = "port";
  readonly local = true;
  private readonly port: PortLike;

  private readonly dispose: () => void;
  private readonly epoch: Epoch;

  constructor(
    port: PortLike,
    nodeId: string,
    epoch: Epoch,
    onError?: (error: unknown) => void,
  ) {
    super(nodeId, onError);

    this.epoch = epoch;

    if (linked.has(port)) {
      throw new SwarmError("rejected", "REJECTED", "port is already linked");
    }

    linked.add(port);

    this.port = port;

    const onClose = () => {
      const closed = this.epoch.ended;

      this.close();

      if (!closed) {
        this.events.emit("close");
      }
    };

    const onMessage = (event: { data: unknown }) => {
      if (
        isObject(event.data) &&
        "t" in event.data &&
        event.data.t === "close"
      ) {
        onClose();
        return;
      }

      const message = parseEnvelope(event.data);

      if (message === undefined) {
        this.drop("frame could not be decoded");
        return;
      }

      this.events.emit("envelope", message);
    };

    this.dispose = () => {
      this.port.removeEventListener("message", onMessage);
      this.port.removeEventListener("close", onClose);
    };

    this.port.addEventListener("message", onMessage);
    this.port.addEventListener("close", onClose);
    this.port.start();
  }

  get writable() {
    return this.epoch.live;
  }

  send(frame: Frame) {
    if (!this.epoch.live) {
      return false;
    }

    try {
      this.port.postMessage(frame.message);
    } catch (err) {
      if (err instanceof Error && err.name === "DataCloneError") {
        throw err;
      }

      throw new SwarmError("failed", "CLOSED", messageOf(err), true);
    }

    return true;
  }

  close() {
    if (this.epoch.ended) {
      return;
    }

    this.epoch.abort();
    this.dispose();
    this.port.postMessage({ t: "close" });
    this.port.close();
  }
}
