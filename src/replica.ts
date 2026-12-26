/*
 * replica.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { isRetriable } from "./errors.ts";
import { reportError } from "./events.ts";
import { createStore, snapshotMethod } from "./store.ts";
import type { Node } from "./node.ts";
import type { Revision } from "./store.ts";
import type { StateOp } from "./delta.ts";

export type ReplicaOptions<T> = {
  onUpdate?: (
    value: T | undefined,
    changed: boolean,
    ops: readonly StateOp[] | undefined,
  ) => void;
  onError?: (error: Error) => void;
};

export type Replica<T> = {
  readonly revision: Revision<T> | undefined;
  receive(input: unknown): void;
  sync(): Promise<void>;
  close(): void;
};

export function createReplica<T>(
  node: Node,
  name: string,
  options?: ReplicaOptions<T>,
): Replica<T> {
  const store = createStore<T>();
  const onUpdate = options?.onUpdate;
  const onError = options?.onError;
  const epoch = node.epoch.child();

  let pulling: Promise<void> | undefined;
  let repull = false;
  let closed = false;

  const fail = (failure: unknown) => {
    const error =
      failure instanceof Error ? failure : new Error(String(failure));

    if (!isRetriable(error)) {
      reportError(node.events, error);
    }

    if (onError !== undefined) {
      try {
        onError(error);
      } catch (thrown) {
        reportError(node.events, thrown);
      }
    }
  };

  const pull = () => {
    if (pulling !== undefined) {
      return pulling;
    }

    if (closed) {
      return Promise.resolve();
    }

    const since = store.raw === undefined ? null : store.version;
    const cycle = epoch.child();
    let task: Promise<void>;

    try {
      task = node
        .call(name, snapshotMethod, [since], { signal: cycle.signal })
        .then(
          (snapshot) => {
            if (!cycle.live) {
              return;
            }

            replica.receive(snapshot);
          },
          (failure: unknown) => {
            if (!cycle.live) {
              return;
            }

            fail(failure);
          },
        );
    } catch (failure) {
      task = Promise.resolve().then(() => {
        if (cycle.live) {
          fail(failure);
        }
      });
    }

    pulling = task;

    void task.then(() => {
      cycle.abort();

      if (pulling === task) {
        pulling = undefined;

        if (repull && !closed) {
          repull = false;
          void pull();
        }
      }
    });

    return task;
  };

  const replica: Replica<T> = {
    get revision() {
      const value = store.raw;

      return value === undefined
        ? undefined
        : { version: store.version, value };
    },

    receive(input) {
      if (closed) {
        return;
      }

      const before = store.raw;
      const result = store.apply(input);

      if (result === "gap") {
        if (pulling !== undefined) {
          repull = true;
        }

        void pull();
        return;
      }

      if (result !== "applied") {
        return;
      }

      const value = store.raw;

      onUpdate?.(value, value !== before, store.takeOps());
    },

    sync() {
      return pull();
    },

    close() {
      if (closed) {
        return;
      }

      closed = true;
      epoch.abort();
      pulling = undefined;
      repull = false;
      store.reset();
    },
  };

  return replica;
}
