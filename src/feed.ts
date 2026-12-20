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
import { readonly } from "./object.ts";
import { createReplica } from "./replica.ts";
import type { Node } from "./node.ts";
import type { Replica } from "./replica.ts";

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

  let feed!: Feed<T>;

  const openReplica = () => {
    replica = createReplica<T>(node, name, {
      onUpdate: (value, changed) => {
        feed.hasValue = true;
        settleReady();

        if (!changed) {
          return;
        }

        const current = readonly(value as T);

        feed.value = current;

        for (const view of feed.views) {
          view.value = current;

          for (const handler of view.handlers) {
            try {
              handler(current);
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
      ready = armReady();
      feed.ready = ready;
    },

    apply(input) {
      replica?.receive(input);
    },

    pull() {
      const syncing = replica?.sync();
      return syncing !== undefined ? syncing : Promise.resolve();
    },

    dispose() {
      feed.stop();

      feed.value = undefined;
      feed.views.clear();
    },
  };

  return feed;
}
