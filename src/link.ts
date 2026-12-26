/*
 * link.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { eventlite } from "eventlite.js";
import { SwarmError } from "./errors.ts";
import { rethrowAsync } from "./events.ts";
import { frame } from "./frame.ts";
import { protocolVersion } from "./envelope.ts";
import type { EventLite } from "eventlite.js";
import type { Frame } from "./frame.ts";
import type { Envelope, EnvelopeHandler, PassiveMode } from "./envelope.ts";

export type LinkEvents = {
  envelope: EnvelopeHandler;
  drop: (error: SwarmError) => void;
  drain: () => void;
  close: () => void;
};

export type LinkTransport = "port" | "socket" | "websocket";

export abstract class Link {
  readonly nodeId: string;
  abstract readonly transport: LinkTransport;
  abstract readonly local: boolean;
  abstract readonly writable: boolean;
  readonly events: EventLite<LinkEvents>;

  abstract send(frame: Frame): boolean;
  abstract close(): void;

  constructor(
    nodeId: string,
    onError: (error: unknown) => void = rethrowAsync,
  ) {
    this.nodeId = nodeId;
    this.events = eventlite<LinkEvents>({
      allowDuplicate: true,
      isolate: { onError },
    });
  }

  protected drop(message: string) {
    this.events.emit(
      "drop",
      new SwarmError("failed", "FRAME_DROPPED", message, false),
    );
  }

  hello(
    startup: number,
    token: string,
    cluster: string,
    passive?: PassiveMode,
  ) {
    return this.handshake("hello", startup, token, cluster, passive);
  }

  accept(
    startup: number,
    token: string,
    cluster: string,
    passive?: PassiveMode,
  ) {
    return this.handshake("accept", startup, token, cluster, passive);
  }

  private handshake(
    t: "hello" | "accept",
    startup: number,
    token: string,
    cluster: string,
    passive?: PassiveMode,
  ) {
    return this.send(
      frame({
        t,
        from: this.nodeId,
        version: protocolVersion,
        startup,
        token,
        cluster,
        passive,
      } as Envelope),
    );
  }
}
