/*
 * feed.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { reportError } from "./events.ts";
import { isObject, isPlainObject, readonly } from "./object.ts";
import { createReplica } from "./replica.ts";
import type { Node } from "./node.ts";
import type { Replica } from "./replica.ts";
import type { StateOp } from "./delta.ts";

type StateKey<K> = K extends string ? K : K extends number ? `${K}` : never;

type StateEntry<T> = {
  [K in keyof T]: readonly [StateKey<K>, T[K], T[K] | undefined];
}[keyof T];

type StateRemoval<T> = {
  [K in keyof T]: readonly [StateKey<K>, T[K]];
}[keyof T];

type ObjectChange<T> = {
  readonly updated: readonly StateEntry<T>[];
  readonly removed: readonly StateRemoval<T>[];
};

export type StateChange<T> = T extends readonly unknown[] | Date | Uint8Array
  ? { readonly value: T; readonly previous: T | undefined }
  : T extends object
    ? ObjectChange<T>
    : { readonly value: T; readonly previous: T | undefined };

export type View<T> = {
  value: T | undefined;
  handlers: Set<(change: StateChange<T>) => void>;
  onError?: (error: Error) => void;
};

export type Feed<T> = {
  value: T | undefined;
  hasValue: boolean;
  ready: Promise<void>;
  views: Set<View<T>>;
  start(): void;
  stop(): void;
  apply(input: unknown): void;
  pull(): Promise<void>;
  dispose(): void;
};

export function createFeed<T>(
  node: Node,
  name: string,
  topic: string,
): Feed<T> {
  let settleReady!: () => void;

  const armReady = () =>
    new Promise<void>((resolve) => {
      settleReady = resolve;
    });

  let ready = armReady();
  let started = false;
  let replica: Replica<T> | undefined;

  const unsubscribes: Array<() => void> = [];

  let previous: T | undefined;
  let hasPrevious = false;

  let feed!: Feed<T>;

  const openReplica = () => {
    replica = createReplica<T>(node, name, {
      onUpdate: (value, changed, ops) => {
        feed.hasValue = true;
        settleReady();

        if (!changed) {
          return;
        }

        const raw = value as T;

        if (hasPrevious && Object.is(previous, raw)) {
          return;
        }

        let hasHandlers = false;

        for (const view of feed.views) {
          if (view.handlers.size > 0) {
            hasHandlers = true;
            break;
          }
        }

        const current = readonly(raw);
        const change = hasHandlers
          ? computeChange(previous, hasPrevious, raw, current, ops)
          : undefined;

        previous = raw;
        hasPrevious = true;

        feed.value = current;

        for (const view of feed.views) {
          view.value = current;
        }

        if (change === undefined) {
          return;
        }

        for (const view of feed.views) {
          for (const handler of view.handlers) {
            try {
              handler(change);
            } catch (error) {
              reportError(node.events, error);
            }
          }
        }
      },
      onError: (error) => {
        for (const view of feed.views) {
          try {
            view.onError?.(error);
          } catch (thrown) {
            reportError(node.events, thrown);
          }
        }
      },
    });
  };

  feed = {
    value: undefined,
    hasValue: false,
    ready,
    views: new Set(),

    start() {
      if (started) {
        return;
      }

      started = true;
      openReplica();

      unsubscribes.push(
        node.subscribe(topic, (input) => replica?.receive(input)),
        node.watch(name, (event) => {
          if (event.type === "up" && event.instance.meta.phase === "owner") {
            void replica?.sync();
          }
        }),
        node.events.on("close", feed.dispose),
      );
    },

    stop() {
      started = false;
      replica?.close();
      replica = undefined;

      for (const unsubscribe of unsubscribes) {
        unsubscribe();
      }

      unsubscribes.length = 0;

      feed.hasValue = false;
      previous = undefined;
      hasPrevious = false;
      ready = armReady();
      feed.ready = ready;
    },

    apply(input) {
      replica?.receive(input);
    },

    pull() {
      return replica?.sync() ?? Promise.resolve();
    },

    dispose() {
      feed.stop();

      feed.value = undefined;
      feed.views.clear();
    },
  };

  return feed;
}

function changedKeys(
  ops: readonly StateOp[] | undefined,
): Set<string> | undefined {
  if (ops === undefined) {
    return undefined;
  }

  const keys = new Set<string>();

  for (const op of ops) {
    const path = op[1];

    if (path.length === 0) {
      return undefined;
    }

    keys.add(String(path[0]));
  }

  return keys;
}

function computeChange<T>(
  previous: T | undefined,
  hasPrevious: boolean,
  next: T,
  current: T,
  ops: readonly StateOp[] | undefined,
): StateChange<T> | undefined {
  if (!isObject(next) || !isPlainObject(next)) {
    return {
      value: current,
      previous: hasPrevious ? readonly(previous as T) : undefined,
    } as unknown as StateChange<T>;
  }

  const beforeRaw =
    hasPrevious && isObject(previous) && isPlainObject(previous)
      ? (previous as Record<string, unknown>)
      : undefined;

  const before =
    beforeRaw !== undefined
      ? (readonly(beforeRaw) as Record<string, unknown>)
      : undefined;

  const after = next as Record<string, unknown>;
  const values = current as Record<string, unknown>;
  const updated: Array<readonly [string, unknown, unknown]> = [];
  const removed: Array<readonly [string, unknown]> = [];
  const keys = changedKeys(ops);

  if (keys !== undefined) {
    for (const key of keys) {
      if (beforeRaw === undefined) {
        updated.push([key, values[key], undefined]);
      } else if (!Object.hasOwn(after, key)) {
        removed.push([key, before?.[key]]);
      } else if (!Object.is(beforeRaw[key], after[key])) {
        updated.push([key, values[key], before?.[key]]);
      }
    }
  } else {
    if (beforeRaw !== undefined) {
      for (const key of Object.keys(beforeRaw)) {
        if (!Object.hasOwn(after, key)) {
          removed.push([key, before?.[key]]);
        } else if (!Object.is(beforeRaw[key], after[key])) {
          updated.push([key, values[key], before?.[key]]);
        }
      }
    }

    for (const key of Object.keys(after)) {
      if (beforeRaw === undefined || !Object.hasOwn(beforeRaw, key)) {
        updated.push([key, values[key], undefined]);
      }
    }
  }

  if (updated.length === 0 && removed.length === 0) {
    return undefined;
  }

  return { updated, removed } as unknown as StateChange<T>;
}
