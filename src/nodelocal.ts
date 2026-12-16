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

import { eventlite } from "eventlite.js";
import { SwarmError, toSwarmError } from "./errors.ts";
import { withTimeout } from "./timeout.ts";
import { rethrowAsync } from "./events.ts";
import { hasOwn, isThenable } from "./object.ts";
import type { EventLite } from "eventlite.js";
import type { NodeLink } from "./nodelink.ts";
import type {
  InstanceMeta,
  Observable,
  Registry,
  Source,
  WatchHandler,
} from "./registry.ts";
import type { Epoch } from "./epoch.ts";

export type CallContext = {
  readonly from: string;
  readonly signal: AbortSignal;
};

export type Methods<M = Record<string, any>> = Record<
  Exclude<keyof M, typeof Symbol.dispose>,
  (ctx: CallContext, ...args: any[]) => any
> &
  Partial<Disposable>;

export type TopicHandler = (data: unknown, origin: string) => void;

export class NodeLocal implements Observable {
  private readonly nodeId: string;
  private readonly epoch: Epoch;
  private readonly registry: Registry;
  private readonly source: Source = {};
  private readonly services = new Map<string, Methods>();
  private readonly topics: EventLite<string>;

  constructor(
    nodeId: string,
    epoch: Epoch,
    registry: Registry,
    onError?: (error: unknown) => void,
  ) {
    this.nodeId = nodeId;
    this.epoch = epoch;
    this.registry = registry;
    this.topics = eventlite<string>({
      allowDuplicate: true,
      isolate: { onError: onError !== undefined ? onError : rethrowAsync },
    });
  }

  drain() {
    this.registry.drain(this.source);
  }

  register(service: string, methods: Methods, meta: InstanceMeta) {
    this.checkOpen();

    const previous = this.services.get(service);

    this.services.set(service, methods);

    try {
      return this.registry.assert(this.source, service, this.nodeId, meta);
    } catch (error) {
      if (previous === undefined) {
        this.services.delete(service);
      } else {
        this.services.set(service, previous);
      }

      throw error;
    }
  }

  unregister(service: string, methods?: Methods) {
    this.checkOpen();

    if (methods !== undefined && this.services.get(service) !== methods) {
      return undefined;
    }

    if (!this.services.delete(service)) {
      return undefined;
    }

    return this.registry.retract(this.source, service, this.nodeId);
  }

  has(service: string) {
    if (!this.epoch.live) {
      return false;
    }

    return this.services.has(service);
  }

  hasMethod(service: string, method: string) {
    if (!this.epoch.live) {
      return false;
    }

    const methods = this.services.get(service);

    return (
      methods !== undefined &&
      hasOwn(methods, method) &&
      typeof methods[method] === "function"
    );
  }

  call(
    service: string,
    method: string,
    ctx: CallContext,
    args: unknown[],
    timeout?: number,
  ) {
    this.checkOpen();

    const methods = this.services.get(service);

    if (methods === undefined) {
      throw new SwarmError(
        "not-found",
        "NOT_FOUND",
        `service not found: ${service}`,
        true,
      );
    }

    const handler = hasOwn(methods, method) ? methods[method] : undefined;

    if (typeof handler !== "function") {
      throw new SwarmError(
        "not-found",
        "NOT_FOUND",
        `method not found: ${service}.${method}`,
        true,
      );
    }

    let value;

    try {
      value = handler.call(methods, ctx, ...args);
    } catch (error) {
      throw toSwarmError(error, "FAILED");
    }

    const result = isThenable(value)
      ? Promise.resolve(value).catch((error: unknown) => {
          throw toSwarmError(error, "FAILED");
        })
      : value;

    if (timeout === undefined) {
      return result;
    }

    return withTimeout(
      result,
      { timeout },
      {
        timeoutError: () =>
          new SwarmError(
            "timeout",
            "TIMEOUT",
            `call timed out: ${service}.${method}`,
          ),
      },
    );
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
    this.checkOpen();
    this.topics.emit(topic, data, origin);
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
    this.checkOpen();
    return this.topics.on(topic, handler);
  }

  close() {
    this.registry.forget(this.source);
    this.epoch.abort();
  }

  private checkOpen() {
    if (!this.epoch.live) {
      throw new SwarmError("rejected", "CLOSED", "local is closed", false);
    }
  }
}
