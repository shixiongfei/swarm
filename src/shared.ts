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
import { hasOwn } from "./object.ts";
import { createOwnerService } from "./owner.ts";
import { createService } from "./service.ts";
import { assertTimeout, withWait } from "./timeout.ts";
import type { Feed, View } from "./feed.ts";
import type { WaitOptions } from "./timeout.ts";
import type { CallContext, Methods } from "./local.ts";
import type { CallOptions, Node } from "./node.ts";
import type { StateApi } from "./owner.ts";
import type { CallResult } from "./router.ts";
import type { Service } from "./service.ts";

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

export type ActionHook = (
  next: (ctx: CallContext, ...args: unknown[]) => unknown,
  name: string,
) => (ctx: CallContext, ...args: unknown[]) => unknown;

export type RemoteApi<M extends Methods> = {
  (options?: CallOptions): RemoteActions<M>;
  to(nodeId: string, options?: CallOptions): RemoteActions<M>;
  all(options?: CallOptions): RemoteAll<M>;
};

export type ServiceView<T, M extends Methods> = {
  readonly local: LocalState<T>;
  readonly remote: RemoteApi<M>;
  ready(options?: WaitOptions): Promise<void>;
  unfollow(): void;
  subscribe(
    handler: (state: T, remote: RemoteApi<M>) => void,
    options?: FollowOptions,
  ): () => void;
};

export type ServiceDefinition<T, M extends Methods> = {
  readonly name: string;
  serve(): Service<M>;
  follow(node: Node, options?: FollowOptions): ServiceView<T, M>;
};

export type StatefulOptions<T, M extends Methods> = {
  name: string;
  requires?: string[];
  hook?: ActionHook;
  resetState?: boolean;
  state: () => T | Promise<T>;
  actions?: (ctx: { node: Node; state: StateApi<T> }) => M | Promise<M>;
};

export type StatelessOptions<M extends Methods> = {
  name: string;
  requires?: string[];
  hook?: ActionHook;
  resetState?: undefined;
  state?: undefined;
  actions: (ctx: { node: Node }) => M | Promise<M>;
};

const reserved = ["$snapshot"] as const;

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
  const requires = options.requires;
  const hook = options.hook;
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
      active: true,
    };

    feed.views.add(view);

    return {
      view,
      close() {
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
  };

  const noState = () =>
    new SwarmError(
      "rejected",
      "NO_STATE",
      `service ${name} has no state`,
      false,
    );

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

    if (hook !== undefined) {
      for (const [key, method] of Object.entries(methods)) {
        methods[key] = hook(method, key);
      }
    }

    return methods;
  };

  return {
    name,

    serve() {
      if (initial === undefined) {
        return createService<M>({
          name,
          requires,
          setup: async ({ node }) => (await buildMethods(node)) as M,
        });
      }

      return createOwnerService<T, M>(
        name,
        initial,
        buildMethods,
        requires,
        resetState,
      );
    },

    follow(node: Node, followOptions: FollowOptions = {}) {
      const feed = initial === undefined ? undefined : obtain(node);
      const opened =
        feed === undefined ? undefined : open(node, feed, followOptions);
      const view = opened?.view;

      if (feed !== undefined && !feed.hasValue && !feed.pulling) {
        void feed.pull();
      }

      const closed = new AbortController();

      const current = (options: WaitOptions) => {
        const instance = node.waitFor(name, options).then(
          () => {},
          (error: unknown) => {
            if (error instanceof SwarmError && error.code === "CLOSED") {
              return;
            }
            throw error;
          },
        );

        return feed === undefined
          ? instance
          : Promise.all([feed.ready, instance]).then(() => {});
      };

      const local: LocalState<T> = {
        get state() {
          return view?.value;
        },
        onChange(handler) {
          if (view === undefined) {
            return () => {};
          }

          view.handlers.add(handler);

          return () => {
            view.handlers.delete(handler);
          };
        },
      };

      const remote = Object.assign(
        (options?: CallOptions) =>
          actionProxy<RemoteActions<M>>((method, args) =>
            node.call(name, method, args, options),
          ),
        {
          to(nodeId: string, options?: CallOptions) {
            return actionProxy<RemoteActions<M>>((method, args) =>
              node.callTo(nodeId, name, method, args, options),
            );
          },
          all(options?: CallOptions) {
            return actionProxy<RemoteAll<M>>((method, args) =>
              node.callAll(name, method, args, options),
            );
          },
        },
      );

      return {
        local,

        remote,

        ready(options: WaitOptions = {}) {
          const { timeout, signal } = options;

          if (timeout !== undefined) {
            try {
              assertTimeout(timeout);
            } catch (err) {
              return Promise.reject(err);
            }
          }

          const call = new AbortController();
          const releases: Array<() => void> = [];

          for (const source of [closed.signal, signal]) {
            if (source === undefined) {
              continue;
            }

            if (source.aborted) {
              call.abort();
              continue;
            }

            const onAbort = () => call.abort();

            source.addEventListener("abort", onAbort, { once: true });
            releases.push(() => source.removeEventListener("abort", onAbort));
          }

          return withWait(
            current({ signal: call.signal }),
            { timeout, signal: call.signal },
            () =>
              new SwarmError("timeout", "TIMEOUT", `wait timed out: ${name}`),
            () => {
              for (const off of releases) {
                off();
              }

              call.abort();
            },
          );
        },

        unfollow() {
          closed.abort();
          opened?.close();
        },

        subscribe(handler, options: FollowOptions = {}) {
          if (initial === undefined) {
            throw noState();
          }

          const feed = obtain(node);
          const subscription = open(node, feed, options);
          const deliver = (state: T) => handler(state, remote);

          subscription.view.handlers.add(deliver);

          if (feed.hasValue) {
            deliver(feed.value as T);
          } else if (!feed.pulling) {
            void feed.pull();
          }

          return subscription.close;
        },
      };
    },
  };
}
