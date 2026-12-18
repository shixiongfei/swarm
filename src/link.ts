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
import { SwarmError, toSwarmError } from "./errors.ts";
import { rethrowAsync } from "./events.ts";
import { frame } from "./frame.ts";
import { protocolVersion } from "./envelope.ts";
import type { EventLite } from "eventlite.js";
import type { Frame } from "./frame.ts";
import type { Envelope, EnvelopeHandler, PassiveMode } from "./envelope.ts";

export type LinkEvents = {
  envelope: EnvelopeHandler;
  drop: (error: SwarmError) => void;
  close: () => void;
};

export type LinkTransport = "port" | "socket" | "websocket";

export abstract class Link {
  readonly nodeId: string;
  abstract readonly transport: LinkTransport;
  abstract readonly local: boolean;
  readonly events: EventLite<LinkEvents>;

  abstract send(frame: Frame): void;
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
    this.handshake("hello", startup, token, cluster, passive);
  }

  accept(
    startup: number,
    token: string,
    cluster: string,
    passive?: PassiveMode,
  ) {
    this.handshake("accept", startup, token, cluster, passive);
  }

  private handshake(
    t: "hello" | "accept",
    startup: number,
    token: string,
    cluster: string,
    passive?: PassiveMode,
  ) {
    this.send(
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

  call(
    id: string,
    to: string,
    service: string,
    method: string,
    args: unknown[],
    timeout: number,
    ttl?: number,
    target?: string,
  ) {
    const message: Extract<Envelope, { t: "call" }> = {
      t: "call",
      id,
      from: this.nodeId,
      to,
      service,
      method,
      args,
      timeout,
    };

    if (target !== undefined) {
      message.target = target;
    }

    if (ttl !== undefined) {
      message.ttl = ttl;
    }

    this.send(frame(message));
  }

  cancel(id: string, to: string, code?: string) {
    const message: Extract<Envelope, { t: "cancel" }> = {
      t: "cancel",
      id,
      from: this.nodeId,
      to,
    };

    if (code !== undefined) {
      message.code = code;
    }

    this.send(frame(message));
  }

  reply(id: string, to: string, value: unknown) {
    this.send(frame({ t: "reply", id, from: this.nodeId, to, value }));
  }

  fail(id: string, to: string, error: unknown) {
    const failure = toSwarmError(error, "FAILED");

    this.send(
      frame({
        t: "error",
        id,
        from: this.nodeId,
        to,
        kind: failure.kind,
        code: failure.code,
        retriable: failure.retriable,
        message: failure.message,
      }),
    );
  }
}
