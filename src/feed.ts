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
import { hasOwn } from "./object.ts";
import type { Node } from "./node.ts";

export type LocalState<T> = {
  readonly state: T | undefined;
  readonly ready: Promise<void>;
  onChange(handler: (next: T) => void): () => void;
  unfollow(): void;
};

export type FollowOptions = {
  onError?: (error: Error) => void;
};

export type Snapshot<T> = {
  version: number;
  value: T;
};

export const sharedTopic = (name: string) => `$swarm:${name}`;

export function isSnapshot(value: unknown): value is Snapshot<unknown> {
  return (
    typeof value === "object" &&
    value !== null &&
    Number.isInteger((value as Snapshot<unknown>).version) &&
    hasOwn(value, "value")
  );
}

export type View<T> = {
  value: T | undefined;
  handlers: Set<(next: T) => void>;
  onError?: (error: Error) => void;
  active: boolean;
};

export type Feed<T> = {
  version: number;
  value: T | undefined;
  hasValue: boolean;
  ready: Promise<void>;
  views: Set<View<T>>;
  pulling?: Promise<void>;
  resolveReady(): void;
  start(): void;
  apply(input: unknown): void;
  pull(): Promise<void>;
  dispose(): void;
};

export function createFeed<T>(
  node: Node,
  name: string,
  topic: string,
): Feed<T> {
  let resolveReady!: () => void;

  const ready = new Promise<void>((resolve) => {
    resolveReady = resolve;
  });

  const unsubscribes: Array<() => void> = [];

  const feed: Feed<T> = {
    version: Number.NEGATIVE_INFINITY,
    value: undefined,
    hasValue: false,
    ready,
    views: new Set(),

    resolveReady,

    start() {
      unsubscribes.push(
        node.subscribe(topic, feed.apply),
        node.watch(name, (event) => {
          if (event.type === "up") {
            void feed.pull();
          }
        }),
        node.events.on("close", feed.dispose),
      );
    },

    apply(input) {
      if (!isSnapshot(input) || input.version <= feed.version) {
        return;
      }

      const value = input.value as T;

      feed.version = input.version;
      feed.value = value;
      feed.hasValue = true;
      feed.resolveReady();

      for (const view of feed.views) {
        view.value = value;

        for (const handler of view.handlers) {
          handler(value);
        }
      }
    },

    pull() {
      if (feed.pulling !== undefined) {
        return feed.pulling;
      }

      const task = node.call(name, "$snapshot").then(
        (snapshot) => feed.apply(snapshot),
        (failure: unknown) => {
          const error =
            failure instanceof Error ? failure : new Error(String(failure));

          if (!isRetriable(error)) {
            reportError(node.events, error);
          }

          for (const view of feed.views) {
            view.onError?.(error);
          }
        },
      );

      feed.pulling = task;

      void task.then(() => {
        if (feed.pulling === task) {
          feed.pulling = undefined;
        }
      });

      return task;
    },

    dispose() {
      feed.resolveReady();

      for (const unsubscribe of unsubscribes) {
        unsubscribe();
      }

      unsubscribes.length = 0;
      feed.views.clear();
    },
  };

  return feed;
}
