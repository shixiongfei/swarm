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
import type { Feed, FollowOptions, LocalState, View } from "./feed.ts";
import type { CallContext, Methods } from "./local.ts";
import type { CallOptions, Node } from "./node.ts";
import type { StateApi } from "./owner.ts";
import type { CallResult } from "./router.ts";
import type { Service } from "./service.ts";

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

export type ServiceView<T, M extends Methods> = RemoteActions<M> & {
  readonly local: LocalState<T>;
};

export type ServiceDefinition<T, M extends Methods> = {
  readonly name: string;
  serve(): Service<M>;
  follow(node: Node, options?: FollowOptions): Promise<ServiceView<T, M>>;
  subscribe(
    node: Node,
    handler: (state: T) => void,
    options?: FollowOptions,
  ): () => void;
  remote(node: Node, options?: CallOptions): RemoteActions<M>;
  to(node: Node, nodeId: string, options?: CallOptions): RemoteActions<M>;
  all(node: Node, options?: CallOptions): RemoteAll<M>;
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

const reserved = ["local", "$snapshot"] as const;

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

    async follow(node: Node, followOptions: FollowOptions = {}) {
      if (initial === undefined) {
        throw noState();
      }

      const feed = obtain(node);
      const { view, close } = open(node, feed, followOptions);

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
        unfollow: close,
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

    subscribe(
      node: Node,
      handler: (state: T) => void,
      options: FollowOptions = {},
    ) {
      if (initial === undefined) {
        throw noState();
      }

      const feed = obtain(node);
      const { view, close } = open(node, feed, options);

      view.handlers.add(handler);

      if (feed.hasValue) {
        handler(feed.value as T);
      } else if (!feed.pulling) {
        void feed.pull();
      }

      return close;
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
