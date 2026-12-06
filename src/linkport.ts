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
import { SwarmError } from "./errors.ts";
import { parseEnvelope } from "./envelope.ts";
import type { Frame } from "./frame.ts";

const linked = new WeakSet<MessagePort>();

export class LinkPort extends Link {
  readonly transport = "port";
  readonly local = true;
  private readonly port: MessagePort;

  private readonly dispose: () => void;
  private closed = false;

  constructor(
    port: MessagePort,
    nodeId: string,
    onError?: (error: unknown) => void,
  ) {
    super(nodeId, onError);

    if (linked.has(port)) {
      throw new SwarmError("rejected", "REJECTED", "port is already linked");
    }

    linked.add(port);

    this.port = port;

    const onClose = () => {
      const closed = this.closed;

      this.close();

      if (!closed) {
        this.events.emit("close");
      }
    };

    const onMessage = (event: MessageEvent) => {
      if (
        event.data !== null &&
        event.data !== undefined &&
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

  send(frame: Frame) {
    if (this.closed) {
      return;
    }

    try {
      this.port.postMessage(frame.message);
    } catch (err) {
      if (err instanceof Error && err.name === "DataCloneError") {
        throw err;
      }

      throw new SwarmError(
        "failed",
        "CLOSED",
        err instanceof Error ? err.message : String(err),
        true,
      );
    }
  }

  close() {
    if (this.closed) {
      return;
    }

    this.closed = true;
    this.dispose();
    this.port.postMessage({ t: "close" });
    this.port.close();
  }
}
