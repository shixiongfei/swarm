/*
 * pending.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { randomId } from "./random.ts";
import { cancelled, withTimeout } from "./timeout.ts";
import { SwarmError } from "./errors.ts";
import type { ErrorCode } from "./errors.ts";

type Entry = {
  resolve(value: unknown): void;
  reject(error: SwarmError): void;
  abandon?: (code?: ErrorCode) => void;
};

export class PendingCalls {
  private readonly entries = new Map<string, Entry>();

  get size() {
    return this.entries.size;
  }

  call(
    send: (id: string) => void | ((code?: ErrorCode) => void),
    timeout: number,
    timeoutError: () => SwarmError,
    sendError: (cause: unknown) => SwarmError,
    signal?: AbortSignal,
  ) {
    if (signal !== undefined && signal.aborted) {
      return Promise.reject(cancelled());
    }

    const id = randomId();

    const reply = new Promise<unknown>((resolve, reject) => {
      const entry: Entry = { resolve, reject };

      this.entries.set(id, entry);

      try {
        const abandon = send(id);
        entry.abandon = abandon !== undefined ? abandon : undefined;
      } catch (err) {
        this.entries.delete(id);
        reject(sendError(err));
      }
    });

    return withTimeout(
      reply,
      { timeout, signal },
      {
        timeoutError,
        onSettle: (reason) => {
          this.take(id)?.abandon?.(
            reason === "timeout" ? "TIMEOUT" : undefined,
          );
        },
      },
    );
  }

  settle(id: string, value: unknown) {
    const entry = this.take(id);

    if (entry === undefined) {
      return;
    }

    entry.resolve(value);
  }

  reject(id: string, error: SwarmError) {
    const entry = this.take(id);

    if (entry === undefined) {
      return;
    }

    entry.reject(error);
  }

  clear(error: () => SwarmError) {
    if (this.entries.size === 0) {
      return;
    }

    const failure = error();

    for (const entry of this.entries.values()) {
      entry.reject(failure);
    }

    this.entries.clear();
  }

  private take(id: string) {
    const entry = this.entries.get(id);

    if (entry === undefined) {
      return undefined;
    }

    this.entries.delete(id);

    return entry;
  }
}
