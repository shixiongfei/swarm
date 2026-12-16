/*
 * nodelocal.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { SwarmError } from "./errors.ts";
import { Local } from "./local.ts";
import { Registry } from "./registry.ts";
import type { NodeLink } from "./nodelink.ts";
import type { CallContext, Methods, TopicHandler } from "./local.ts";
import type {
  InstanceMeta,
  Observable,
  Source,
  WatchHandler,
} from "./registry.ts";
import type { Epoch } from "./epoch.ts";

export class NodeLocal implements Observable {
  private readonly nodeId: string;
  private readonly epoch: Epoch;
  private readonly registry: Registry;
  private readonly source: Source = {};
  private readonly local: Local;

  constructor(
    nodeId: string,
    epoch: Epoch,
    registry: Registry,
    onError?: (error: unknown) => void,
  ) {
    this.nodeId = nodeId;
    this.epoch = epoch;
    this.registry = registry;
    this.local = new Local({ onError, epoch: this.epoch.child() });
  }

  drain() {
    this.registry.drain(this.source);
  }

  register(service: string, methods: Methods, meta: InstanceMeta) {
    this.local.register(service, methods);
    return this.registry.assert(this.source, service, this.nodeId, meta);
  }

  unregister(service: string, methods?: Methods) {
    if (!this.local.unregister(service, methods)) {
      return undefined;
    }

    return this.registry.retract(this.source, service, this.nodeId);
  }

  has(service: string) {
    return this.local.has(service);
  }

  hasMethod(service: string, method: string) {
    return this.local.hasMethod(service, method);
  }

  call(
    service: string,
    method: string,
    ctx: CallContext,
    args: unknown[],
    timeout?: number,
  ) {
    return this.local.invoke(service, method, ctx, args, timeout);
  }

  context(source?: NodeLink, signal?: AbortSignal): CallContext {
    return {
      from:
        source !== undefined && source.peerId !== undefined
          ? source.peerId
          : this.nodeId,
      signal: signal !== undefined ? signal : new AbortController().signal,
    };
  }

  publish(topic: string, data: unknown, origin: string) {
    this.local.publish(topic, data, origin);
  }

  registrations() {
    return this.registry.from(this.source);
  }

  watch(handler: WatchHandler): () => void;
  watch(service: string, handler: WatchHandler): () => void;
  watch(service: string | WatchHandler, handler?: WatchHandler) {
    if (typeof service === "function") {
      return this.registry.watchSource(this.source, service);
    }

    if (handler === undefined) {
      throw new SwarmError("rejected", "REJECTED", "watch handler is required");
    }

    return this.registry.watchSource(this.source, service, handler);
  }

  subscribe(topic: string, handler: TopicHandler) {
    return this.local.subscribe(topic, handler);
  }

  close() {
    this.registry.forget(this.source);
    this.epoch.abort();
  }
}
