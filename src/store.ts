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
import { isObject } from "./object.ts";
import type { Delta, StateOp } from "./delta.ts";

export const snapshotMethod = "$snapshot";
export const handoverMethod = "$handover";

export const sharedTopic = (name: string) => `$swarm:${name}`;

export type Snapshot<T> = {
  version: number;
  value: T;
};

export function isSnapshot(value: unknown): value is Snapshot<unknown> {
  return (
    isObject(value) &&
    Number.isInteger((value as Snapshot<unknown>).version) &&
    Object.hasOwn(value, "value")
  );
}

export type StoreResult = "applied" | "stale" | "gap";

export type Revision<T> = {
  version: number;
  value: T;
};

export type Store<T> = {
  readonly version: number;
  readonly raw: T | undefined;
  apply(input: unknown): StoreResult;
  takeOps(): readonly StateOp[] | undefined;
  reset(): void;
};

export function createStore<T>(): Store<T> {
  let revision: Revision<T> | undefined;
  let lastOps: readonly StateOp[] | undefined;
  const empty = Number.NEGATIVE_INFINITY;

  const store: Store<T> = {
    get version() {
      return revision === undefined ? empty : revision.version;
    },
    get raw() {
      return revision?.value;
    },

    takeOps() {
      const ops = lastOps;
      lastOps = undefined;
      return ops;
    },

    apply(input) {
      if (isSnapshot(input)) {
        if (input.version <= store.version) {
          return "stale";
        }

        revision = { version: input.version, value: input.value as T };
        lastOps = undefined;

        return "applied";
      }

      if (!isDelta(input)) {
        return "stale";
      }

      if (input.version <= store.version) {
        return "stale";
      }

      if (revision === undefined || input.since !== revision.version) {
        revision = undefined;
        lastOps = undefined;
        return "gap";
      }

      const next = applyDelta(revision.value, input);

      if (next === undefined) {
        revision = undefined;
        lastOps = undefined;
        return "gap";
      }

      revision = { version: input.version, value: next };
      lastOps = input.ops;

      return "applied";
    },

    reset() {
      revision = undefined;
      lastOps = undefined;
    },
  };

  return store;
}

export function snapshotReply<T>(
  base: Revision<T> | undefined,
  published: Revision<T>,
  since: number | null,
): Snapshot<T> | Delta | null {
  if (since === published.version) {
    return null;
  }

  if (base !== undefined && since === base.version) {
    return {
      version: published.version,
      since,
      ops: diffState(base.value, published.value),
    };
  }

  return { version: published.version, value: published.value };
}
