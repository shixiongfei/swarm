/*
 * store.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { applyDelta, diffState, isDelta } from "./delta.ts";
import { hasOwn, isObject } from "./object.ts";
import type { Delta } from "./delta.ts";

export const snapshotMethod = "$snapshot";

export type Snapshot<T> = {
  version: number;
  value: T;
};

export function isSnapshot(value: unknown): value is Snapshot<unknown> {
  return (
    isObject(value) &&
    Number.isInteger((value as Snapshot<unknown>).version) &&
    hasOwn(value, "value")
  );
}

export type StoreResult = "applied" | "stale" | "gap";

export type Store<T> = {
  version: number;
  raw: T | undefined;
  apply(input: unknown): StoreResult;
  reset(): void;
};

export function createStore<T>(): Store<T> {
  const store: Store<T> = {
    version: Number.NEGATIVE_INFINITY,
    raw: undefined,

    apply(input) {
      if (isSnapshot(input)) {
        if (input.version <= store.version) {
          return "stale";
        }

        store.version = input.version;
        store.raw = input.value as T;

        return "applied";
      }

      if (!isDelta(input)) {
        return "stale";
      }

      if (input.version <= store.version) {
        return "stale";
      }

      if (store.raw === undefined || input.since !== store.version) {
        store.version = Number.NEGATIVE_INFINITY;
        store.raw = undefined;

        return "gap";
      }

      const next = applyDelta(store.raw, input);

      if (next === undefined) {
        store.version = Number.NEGATIVE_INFINITY;
        store.raw = undefined;

        return "gap";
      }

      store.version = input.version;
      store.raw = next;

      return "applied";
    },

    reset() {
      store.version = Number.NEGATIVE_INFINITY;
      store.raw = undefined;
    },
  };

  return store;
}

export function snapshotReply<T>(
  store: Store<T>,
  version: number,
  published: T,
  since: number | null,
): Snapshot<T> | Delta | null {
  if (since === version) {
    return null;
  }

  if (
    typeof since === "number" &&
    since === store.version &&
    store.raw !== undefined
  ) {
    return { version, since, ops: diffState(store.raw, published) };
  }

  return { version, value: published };
}
