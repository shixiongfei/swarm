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

export type WaitOptions = {
  timeout?: number;
  signal?: AbortSignal;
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

export function withCancel<T>(
  promise: T | Promise<T>,
  signal?: AbortSignal,
): Promise<Awaited<T>> {
  if (signal === undefined) {
    return Promise.resolve(promise) as Promise<Awaited<T>>;
  }

  if (signal.aborted) {
    return Promise.reject(
      new SwarmError("cancelled", "CANCELLED", "call was cancelled"),
    );
  }

  return new Promise((resolve, reject) => {
    const onAbort = () =>
      reject(new SwarmError("cancelled", "CANCELLED", "call was cancelled"));

    signal.addEventListener("abort", onAbort, { once: true });

    Promise.resolve(promise).then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
}

export function withWait<T>(
  value: T | Promise<T>,
  options: WaitOptions,
  timeoutError: () => SwarmError,
  onSettle?: () => void,
): Promise<Awaited<T>> {
  const { timeout, signal } = options;

  if (signal !== undefined && signal.aborted) {
    onSettle?.();

    Promise.resolve(value).then(
      () => {},
      () => {},
    );

    return Promise.reject(
      new SwarmError("cancelled", "CANCELLED", "wait was cancelled", false),
    );
  }

  return new Promise<Awaited<T>>((resolve, reject) => {
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const finish = (settle: () => void) => {
      if (settled) {
        return;
      }

      settled = true;

      if (timer !== undefined) {
        clearTimeout(timer);
      }

      if (signal !== undefined) {
        signal.removeEventListener("abort", onAbort);
      }

      settle();
      onSettle?.();
    };

    const onAbort = () =>
      finish(() =>
        reject(
          new SwarmError("cancelled", "CANCELLED", "wait was cancelled", false),
        ),
      );

    if (signal !== undefined) {
      signal.addEventListener("abort", onAbort, { once: true });
    }

    if (timeout !== undefined) {
      timer = setTimeout(
        () => finish(() => reject(timeoutError())),
        timeout,
      );
    }

    Promise.resolve(value).then(
      (result) => finish(() => resolve(result)),
      (cause) => finish(() => reject(cause)),
    );
  });
}

export function withTimeout<T>(
  value: T | Promise<T>,
  timeout: number,
  error: () => SwarmError,
  onTimeout?: () => void,
) {
  return new Promise<Awaited<T>>((resolve, reject) => {
    const timer = setTimeout(() => {
      if (onTimeout !== undefined) {
        onTimeout();
      }

      reject(error());
    }, timeout);

    Promise.resolve(value).then(
      (result) => {
        clearTimeout(timer);
        resolve(result);
      },
      (cause) => {
        clearTimeout(timer);
        reject(cause);
      },
    );
  });
}
