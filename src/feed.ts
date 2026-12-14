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

import { isRetriable } from "./errors.ts";
import { reportError } from "./events.ts";
import { readonly } from "./object.ts";
import { createStore, snapshotMethod } from "./store.ts";
import type { Epoch } from "./epoch.ts";
import type { Node } from "./node.ts";

export const sharedTopic = (name: string) => `$swarm:${name}`;

export type View<T> = {
  value: T | undefined;
  handlers: Set<(next: T) => void>;
  onError?: (error: Error) => void;
};

export type Feed<T> = {
  value: T | undefined;
  hasValue: boolean;
  ready: Promise<void>;
  views: Set<View<T>>;
  pulling?: Promise<void>;
  resolveReady(): void;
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

  const unsubscribes: Array<() => void> = [];
  const store = createStore<T>();
  let repull = false;
  let epoch: Epoch | undefined;

  const feed: Feed<T> = {
    value: undefined,
    hasValue: false,
    ready,
    views: new Set(),

    resolveReady: () => settleReady(),

    start() {
      if (epoch !== undefined) {
        return;
      }

      epoch = node.epoch.child();

      unsubscribes.push(
        node.subscribe(topic, feed.apply),
        node.watch(name, (event) => {
          if (event.type === "up" && event.instance.meta.phase === "owner") {
            void feed.pull();
          }
        }),
        node.events.on("close", feed.dispose),
      );
    },

    stop() {
      epoch?.abort();
      epoch = undefined;

      feed.pulling = undefined;
      repull = false;

      for (const unsubscribe of unsubscribes) {
        unsubscribe();
      }

      unsubscribes.length = 0;

      store.reset();

      feed.hasValue = false;
      ready = armReady();
      feed.ready = ready;
    },

    apply(input) {
      if (epoch === undefined) {
        return;
      }

      const before = store.raw;
      const result = store.apply(input);

      if (result === "gap") {
        if (feed.pulling !== undefined) {
          repull = true;
        }

        void feed.pull();
        return;
      }

      if (result !== "applied") {
        return;
      }

      feed.hasValue = true;
      feed.resolveReady();

      if (store.raw === before) {
        return;
      }

      const value = readonly(store.raw as T);

      feed.value = value;

      for (const view of feed.views) {
        view.value = value;

        for (const handler of view.handlers) {
          try {
            handler(value);
          } catch (error) {
            reportError(node.events, error);
          }
        }
      }
    },

    pull() {
      if (feed.pulling !== undefined) {
        return feed.pulling;
      }

      if (epoch === undefined) {
        return Promise.resolve();
      }

      const since = store.raw === undefined ? null : store.version;
      const cycle = epoch.child();

      const task = node
        .call(name, snapshotMethod, [since], { signal: cycle.signal })
        .then(
          (snapshot) => {
            if (!cycle.live) {
              return;
            }

            feed.apply(snapshot);
          },
          (failure: unknown) => {
            if (!cycle.live) {
              return;
            }

            const error =
              failure instanceof Error ? failure : new Error(String(failure));

            if (!isRetriable(error)) {
              reportError(node.events, error);
            }

            for (const view of feed.views) {
              try {
                view.onError?.(error);
              } catch (thrown) {
                reportError(node.events, thrown);
              }
            }
          },
        );

      feed.pulling = task;

      void task.then(() => {
        cycle.complete();

        if (feed.pulling === task) {
          feed.pulling = undefined;

          if (repull) {
            repull = false;
            void feed.pull();
          }
        }
      });

      return task;
    },

    dispose() {
      repull = false;

      feed.stop();

      feed.value = undefined;
      feed.views.clear();
    },
  };

  return feed;
}
