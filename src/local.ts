/*
 * local.ts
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
import { createEpoch } from "./epoch.ts";
import type { EventLite } from "eventlite.js";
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

export type LocalOptions = {
  onError?: (error: unknown) => void;
  epoch?: Epoch;
};

export class Local {
  private readonly services = new Map<string, Methods>();
  private readonly topics: EventLite<string>;
  private readonly onError: (error: unknown) => void;
  private readonly epoch: Epoch;

  constructor(options: LocalOptions = {}) {
    this.onError =
      options.onError !== undefined ? options.onError : rethrowAsync;
    this.topics = eventlite<string>({
      allowDuplicate: true,
      isolate: { onError: this.onError },
    });
    this.epoch = options.epoch !== undefined ? options.epoch : createEpoch();

    this.epoch.signal.addEventListener("abort", () => this.teardown(), {
      once: true,
    });
  }

  register(service: string, methods: Methods) {
    this.checkOpen();

    this.services.set(service, methods);
  }

  unregister(service: string, methods?: Methods) {
    this.checkOpen();

    if (methods !== undefined && this.services.get(service) !== methods) {
      return false;
    }

    return this.services.delete(service);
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

  invoke(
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

  subscribe(topic: string, handler: TopicHandler) {
    this.checkOpen();
    return this.topics.on(topic, handler);
  }

  publish(topic: string, data: unknown, origin: string) {
    this.checkOpen();
    this.topics.emit(topic, data, origin);
  }

  close() {
    this.epoch.abort();
  }

  private teardown() {
    this.services.clear();
    this.topics.removeAllListeners();
  }

  private checkOpen() {
    if (!this.epoch.live) {
      throw new SwarmError("rejected", "CLOSED", "local is closed", false);
    }
  }
}
