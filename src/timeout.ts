/*
 * timeout.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { SwarmError } from "./errors.ts";
import { toArray } from "./object.ts";

export type WaitOptions = {
  timeout?: number;
  signal?: AbortSignal | readonly AbortSignal[];
};

export type SettleReason = "value" | "timeout" | "cancelled";

export type WaitHooks = {
  timeoutError?: () => SwarmError;
  onSettle?: (reason: SettleReason) => void;
};

export function isTimeout(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && value > 0;
}

export function assertTimeout(timeout: number) {
  if (!isTimeout(timeout)) {
    throw new SwarmError(
      "rejected",
      "INVALID_TIMEOUT",
      `invalid timeout: ${timeout}`,
      false,
    );
  }
}

export function cancelled() {
  return new SwarmError("cancelled", "CANCELLED", "cancelled");
}

export function withTimeout<T>(
  value: T | Promise<T>,
  options: WaitOptions = {},
  hooks: WaitHooks = {},
): Promise<Awaited<T>> {
  const { timeout } = options;
  const signals = toArray(options.signal);

  if (timeout !== undefined) {
    try {
      assertTimeout(timeout);
    } catch (err) {
      Promise.resolve(value).then(
        () => {},
        () => {},
      );
      hooks.onSettle?.("timeout");

      return Promise.reject(err);
    }
  }

  for (const signal of signals) {
    if (signal.aborted) {
      Promise.resolve(value).then(
        () => {},
        () => {},
      );
      hooks.onSettle?.("cancelled");

      return Promise.reject(cancelled());
    }
  }

  const timeoutError =
    hooks.timeoutError !== undefined
      ? hooks.timeoutError
      : () => new SwarmError("timeout", "TIMEOUT", "wait timed out");

  return new Promise<Awaited<T>>((resolve, reject) => {
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    function finish(reason: SettleReason, settle: () => void) {
      if (settled) {
        return;
      }

      settled = true;

      if (timer !== undefined) {
        clearTimeout(timer);
      }

      for (const signal of signals) {
        signal.removeEventListener("abort", onAbort);
      }

      settle();
      hooks.onSettle?.(reason);
    }

    function onAbort() {
      finish("cancelled", () => reject(cancelled()));
    }

    for (const signal of signals) {
      signal.addEventListener("abort", onAbort, { once: true });
    }

    if (timeout !== undefined) {
      timer = setTimeout(
        () => finish("timeout", () => reject(timeoutError())),
        timeout,
      );
    }

    Promise.resolve(value).then(
      (result) => finish("value", () => resolve(result)),
      (cause) => finish("value", () => reject(cause)),
    );
  });
}
