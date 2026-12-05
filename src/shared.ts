/*
 * shared.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { SwarmError } from "./errors.ts";
import { reportError } from "./events.ts";
import { hasOwn } from "./object.ts";
import { createService } from "./service.ts";
import type { CallContext, Methods } from "./local.ts";
import type { CallOptions, Node } from "./node.ts";
import type { CallResult } from "./router.ts";
import type { Service } from "./service.ts";

export type StateApi<T> = {
  get(): T;
  set(next: T): void;
  update(updater: (previous: T) => T): void;
};

export type LocalState<T> = {
  readonly state: T | undefined;
  readonly ready: Promise<void>;
  onChange(handler: (next: T) => void): () => void;
  unfollow(): void;
};

export type RemoteActions<M extends Methods> = {
  [K in Exclude<keyof M, typeof Symbol.dispose>]: M[K] extends (
    ctx: CallContext,
    ...args: infer A
  ) => infer R
    ? (...args: A) => Promise<Awaited<R>>
    : never;
};

export type RemoteAll<M extends Methods> = {
  [K in Exclude<keyof M, typeof Symbol.dispose>]: M[K] extends (
    ctx: CallContext,
    ...args: infer A
  ) => infer R
    ? (...args: A) => Promise<CallResult<Awaited<R>>[]>
    : never;
};

export type ServiceView<T, M extends Methods> = RemoteActions<M> & {
  readonly local: LocalState<T>;
};

export type FollowOptions = {
  onError?: (error: Error) => void;
};

export type ServiceDefinition<T, M extends Methods> = {
  readonly name: string;
  serve(): Service<M>;
  follow(node: Node, options?: FollowOptions): Promise<ServiceView<T, M>>;
  remote(node: Node, options?: CallOptions): RemoteActions<M>;
  to(node: Node, nodeId: string, options?: CallOptions): RemoteActions<M>;
  all(node: Node, options?: CallOptions): RemoteAll<M>;
};

export type StatefulOptions<T, M extends Methods> = {
  name: string;
  state: () => T | Promise<T>;
  actions?: (ctx: { node: Node; state: StateApi<T> }) => M | Promise<M>;
};

export type StatelessOptions<M extends Methods> = {
  name: string;
  state?: undefined;
  actions: (ctx: { node: Node }) => M | Promise<M>;
};

type Snapshot<T> = {
  version: number;
  value: T;
};

type View<T> = {
  value: T | undefined;
  handlers: Set<(next: T) => void>;
  onError?: (error: Error) => void;
  active: boolean;
};

type Feed<T> = {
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

const reserved = ["local", "$snapshot"] as const;

export const sharedTopic = (name: string) => `$swarm:${name}`;

function actionProxy<T>(
  invoke: (method: string, args: unknown[]) => unknown,
): T {
  return new Proxy(
    {},
    {
      get: (_target, property) => {
        if (property === "then" || typeof property !== "string") {
          return undefined;
        }
        return (...args: unknown[]) => invoke(property, args);
      },
    },
  ) as T;
}

function isSnapshot(value: unknown): value is Snapshot<unknown> {
  return (
    typeof value === "object" &&
    value !== null &&
    Number.isInteger((value as Snapshot<unknown>).version) &&
    hasOwn(value, "value")
  );
}

function createFeed<T>(node: Node, name: string, topic: string): Feed<T> {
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

          reportError(node.events, error);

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

export function defineService<T, M extends Methods>(
  options: StatefulOptions<T, M>,
): ServiceDefinition<T, M>;
export function defineService<M extends Methods>(
  options: StatelessOptions<M>,
): ServiceDefinition<undefined, M>;
export function defineService<T, M extends Methods>(
  options: StatefulOptions<T, M> | StatelessOptions<M>,
): ServiceDefinition<T, M> {
  const name = options.name;
  const topic = sharedTopic(name);
  const initial = options.state;
  const feeds = new WeakMap<Node, Feed<T>>();
  const build = options.actions as
    | ((ctx: { node: Node; state?: StateApi<T> }) => M | Promise<M>)
    | undefined;

  return {
    name,

    serve() {
      return createService<M>({
        name,
        setup: async ({ node }) => {
          let current!: T;
          let version = 0;

          if (initial !== undefined) {
            current = await initial();
            version = Date.now();
          }

          const state: StateApi<T> = {
            get: () => current,
            set: (next) => {
              current = next;
              version = Math.max(Date.now(), version + 1);
              node.publish(topic, {
                version,
                value: current,
              } satisfies Snapshot<T>);
            },
            update: (updater) => {
              state.set(updater(current));
            },
          };

          const methods: Record<
            string,
            (ctx: CallContext, ...args: unknown[]) => unknown
          > = {};

          if (build !== undefined) {
            Object.assign(
              methods,
              await build(initial !== undefined ? { node, state } : { node }),
            );
          }

          for (const key of reserved) {
            if (hasOwn(methods, key)) {
              throw new SwarmError(
                "rejected",
                "RESERVED_ACTION",
                `action ${key} is reserved`,
                false,
              );
            }
          }

          if (initial !== undefined) {
            methods["$snapshot"] = () => ({
              version,
              value: current,
            });
          }

          return methods as M;
        },
      });
    },

    async follow(node: Node, followOptions: FollowOptions = {}) {
      if (initial === undefined) {
        throw new SwarmError(
          "rejected",
          "NO_STATE",
          `service ${name} has no state`,
          false,
        );
      }

      let feed = feeds.get(node);

      if (feed === undefined) {
        feed = createFeed<T>(node, name, topic);
        feeds.set(node, feed);
        feed.start();
      }

      const view: View<T> = {
        value: feed.value,
        handlers: new Set(),
        onError: followOptions.onError,
        active: true,
      };

      feed.views.add(view);

      if (!feed.hasValue) {
        await feed.pull();
      }

      const local: LocalState<T> = {
        get state() {
          return view.value;
        },
        ready: feed.ready,
        onChange(handler) {
          view.handlers.add(handler);

          return () => {
            view.handlers.delete(handler);
          };
        },
        unfollow() {
          if (!view.active) {
            return;
          }

          view.active = false;
          view.handlers.clear();

          const current = feeds.get(node);

          if (current !== feed) {
            return;
          }

          current.views.delete(view);

          if (current.views.size === 0) {
            current.dispose();
            feeds.delete(node);
          }
        },
      };

      const remote = actionProxy<RemoteActions<M>>((method, args) =>
        node.call(name, method, args),
      );

      return new Proxy(remote, {
        get: (target, property, receiver) =>
          property === "local"
            ? local
            : Reflect.get(target, property, receiver),
      }) as unknown as ServiceView<T, M>;
    },

    remote(node: Node, options?: CallOptions) {
      return actionProxy<RemoteActions<M>>((method, args) =>
        node.call(name, method, args, options),
      );
    },

    to(node: Node, nodeId: string, options?: CallOptions) {
      return actionProxy<RemoteActions<M>>((method, args) =>
        node.callTo(nodeId, name, method, args, options),
      );
    },

    all(node: Node, options?: CallOptions) {
      return actionProxy<RemoteAll<M>>((method, args) =>
        node.callAll(name, method, args, options),
      );
    },
  };
}
