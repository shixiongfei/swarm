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
import { createFeed, sharedTopic } from "./feed.ts";
import { hasOwn, toArray } from "./object.ts";
import { createOwnerService } from "./owner.ts";
import { createService } from "./service.ts";
import { snapshotMethod } from "./store.ts";
import { withTimeout } from "./timeout.ts";
import type { Feed, View } from "./feed.ts";
import type { WaitOptions } from "./timeout.ts";
import type { CallContext, Methods } from "./local.ts";
import type { CallOptions, Node } from "./node.ts";
import type { StateApi } from "./owner.ts";
import type { Service, StatefulService } from "./service.ts";
import type { CallResult } from "./router.ts";

export type FollowOptions = {
  onError?: (error: Error) => void;
};

export type LocalState<T> = {
  readonly state: T | undefined;
  onChange(handler: (next: T) => void): () => void;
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

export type RemoteApi<M extends Methods> = {
  (options?: CallOptions): RemoteActions<M>;
  to(nodeId: string, options?: CallOptions): RemoteActions<M>;
  all(options?: CallOptions): RemoteAll<M>;
};

export type StatelessView<M extends Methods> = {
  readonly remote: RemoteApi<M>;
  ready(options?: WaitOptions): Promise<void>;
  unfollow(): void;
};

export type StatefulView<T, M extends Methods> = StatelessView<M> & {
  readonly local: LocalState<T>;
  subscribe(handler: (state: T, remote: RemoteApi<M>) => void): () => void;
};

export type StatelessService<M extends Methods = Methods> = Service<M>;

export type StatelessDefinition<M extends Methods> = {
  readonly name: string;
  serve(node: Node): Promise<StatelessService<M>>;
  follow(node: Node, options?: FollowOptions): StatelessView<M>;
};

export type StatefulDefinition<T, M extends Methods, I = void> = {
  readonly name: string;
  serve(node: Node, input: I): Promise<StatefulService<T, M>>;
  follow(node: Node, options?: FollowOptions): StatefulView<T, M>;
};

export type StatefulOptions<T, M extends Methods, I = void> = {
  name: string;
  requires?: string[];
  resetState?: boolean;
  state: (input: I) => T | Promise<T>;
  actions?: (ctx: { node: Node; state: StateApi<T> }) => M | Promise<M>;
};

export type StatelessOptions<M extends Methods> = {
  name: string;
  requires?: string[];
  resetState?: undefined;
  state?: undefined;
  actions: (ctx: { node: Node }) => M | Promise<M>;
};

const reserved = [snapshotMethod];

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

export function defineService<T, M extends Methods, I = void>(
  options: StatefulOptions<T, M, I>,
): StatefulDefinition<T, M, I>;
export function defineService<M extends Methods>(
  options: StatelessOptions<M>,
): StatelessDefinition<M>;
export function defineService<T, M extends Methods, I = void>(
  options: StatefulOptions<T, M, I> | StatelessOptions<M>,
): StatefulDefinition<T, M, I> | StatelessDefinition<M> {
  const name = options.name;
  const topic = sharedTopic(name);
  const initial = options.state;
  const requires = options.requires;
  const resetState = options.resetState;
  const feeds = new WeakMap<Node, Feed<T>>();

  const obtain = (node: Node) => {
    let feed = feeds.get(node);

    if (feed === undefined) {
      feed = createFeed<T>(node, name, topic);
      feeds.set(node, feed);
      feed.start();
    }

    return feed;
  };

  const open = (node: Node, feed: Feed<T>, options: FollowOptions) => {
    const view: View<T> = {
      value: feed.value,
      handlers: new Set(),
      onError: options.onError,
    };

    feed.views.add(view);

    return {
      view,
      close() {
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
  };

  const build = options.actions as
    | ((ctx: { node: Node; state?: StateApi<T> }) => M | Promise<M>)
    | undefined;

  const buildMethods = async (node: Node, state?: StateApi<T>) => {
    const methods: Record<
      string,
      (ctx: CallContext, ...args: unknown[]) => unknown
    > = {};

    if (build !== undefined) {
      Object.assign(
        methods,
        await build(state === undefined ? { node } : { node, state }),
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

    return methods;
  };

  return {
    name,

    async serve(node: Node, input: I) {
      if (initial !== undefined && node.passive === "leaf") {
        throw new SwarmError(
          "rejected",
          "STATEFUL_ON_LEAF",
          `stateful service ${name} cannot attach to a leaf node`,
          false,
        );
      }

      if (initial === undefined) {
        return createService<M>(node, {
          name,
          requires,
          setup: async ({ node }) => (await buildMethods(node)) as M,
        });
      }

      return createService<T, M>(
        node,
        createOwnerService<T, M>(
          name,
          () => initial(input),
          buildMethods,
          requires,
          resetState,
        ),
      );
    },

    follow(node: Node, followOptions: FollowOptions = {}) {
      if (initial !== undefined && node.passive === "leaf") {
        throw new SwarmError(
          "rejected",
          "STATEFUL_ON_LEAF",
          `stateful service ${name} cannot be followed on a leaf node`,
          false,
        );
      }

      const feed = initial === undefined ? undefined : obtain(node);
      const opened =
        feed === undefined ? undefined : open(node, feed, followOptions);
      const view = opened?.view;

      if (feed !== undefined && !feed.hasValue && !feed.pulling) {
        void feed.pull();
      }

      const closed = new AbortController();

      const current = (options: WaitOptions) => {
        const instance = node.waitFor(name, options).then(() => {});

        return feed === undefined
          ? instance
          : Promise.all([feed.ready, instance]).then(() => {});
      };

      const unsubscribes = new Set<() => void>();

      const local: LocalState<T> = {
        get state() {
          return view?.value;
        },
        onChange(handler) {
          if (view === undefined || closed.signal.aborted) {
            return () => {};
          }

          view.handlers.add(handler);

          return () => {
            view.handlers.delete(handler);
          };
        },
      };

      const assertLive = () => {
        if (closed.signal.aborted) {
          throw new SwarmError(
            "cancelled",
            "CANCELLED",
            `service ${name} view is closed`,
            false,
          );
        }
      };

      const remote = Object.assign(
        (options?: CallOptions) => {
          assertLive();

          return actionProxy<RemoteActions<M>>((method, args) =>
            node.call(name, method, args, options),
          );
        },
        {
          to(nodeId: string, options?: CallOptions) {
            assertLive();

            return actionProxy<RemoteActions<M>>((method, args) =>
              node.callTo(nodeId, name, method, args, options),
            );
          },
          all(options?: CallOptions) {
            assertLive();

            return actionProxy<RemoteAll<M>>((method, args) =>
              node.callAll(name, method, args, options),
            );
          },
        },
      );

      const control = {
        remote,

        ready(options: WaitOptions = {}) {
          const call = new AbortController();

          return withTimeout(
            current({ signal: call.signal }),
            {
              timeout: options.timeout,
              signal: [...toArray(options.signal), closed.signal],
            },
            {
              timeoutError: () =>
                new SwarmError("timeout", "TIMEOUT", `wait timed out: ${name}`),
              onSettle: () => call.abort(),
            },
          );
        },

        unfollow() {
          closed.abort();
          opened?.close();

          for (const unsubscribe of [...unsubscribes]) {
            unsubscribe();
          }
        },
      };

      if (feed === undefined || view === undefined) {
        return control;
      }

      return {
        ...control,

        local,

        subscribe(handler: (state: T, remote: RemoteApi<M>) => void) {
          assertLive();

          const deliver = (state: T) => handler(state, remote);
          const unsubscribe = () => {
            if (!unsubscribes.delete(unsubscribe)) {
              return;
            }

            view.handlers.delete(deliver);
          };

          unsubscribes.add(unsubscribe);
          view.handlers.add(deliver);

          if (feed.hasValue) {
            deliver(feed.value as T);
          } else if (!feed.pulling) {
            void feed.pull();
          }

          return unsubscribe;
        },
      };
    },
  } as StatefulDefinition<T, M, I> | StatelessDefinition<M>;
}
