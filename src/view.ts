/*
 * view.ts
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
import { toArray } from "./object.ts";
import { withTimeout } from "./timeout.ts";
import type { Feed, View } from "./feed.ts";
import type { CallContext, Methods } from "./local.ts";
import type { CallOptions, Node } from "./node.ts";
import type { CallResult } from "./router.ts";
import type { WaitOptions } from "./timeout.ts";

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

export function createFollow<T, M extends Methods>(
  node: Node,
  followOptions: FollowOptions | undefined,
  name: string,
  stateful: boolean,
  feeds: WeakMap<Node, Feed<T>>,
): StatelessView<M> | StatefulView<T, M> {
  const options = followOptions === undefined ? {} : followOptions;

  if (stateful && node.passive === "leaf") {
    throw new SwarmError(
      "rejected",
      "STATEFUL_ON_LEAF",
      `stateful service ${name} cannot be followed on a leaf node`,
      false,
    );
  }

  const feed = stateful ? obtain(node, name, feeds) : undefined;
  const opened =
    feed === undefined ? undefined : open(node, feed, options, feeds);
  const view = opened?.view;

  if (feed !== undefined && !feed.hasValue && !feed.pulling) {
    void feed.pull();
  }

  const closed = new AbortController();

  const current = (waitOptions: WaitOptions) => {
    const instance = node.waitFor(name, waitOptions).then(() => {});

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
    (callOptions?: CallOptions) => {
      assertLive();

      return actionProxy<RemoteActions<M>>((method, args) =>
        node.call(name, method, args, callOptions),
      );
    },
    {
      to(nodeId: string, callOptions?: CallOptions) {
        assertLive();

        return actionProxy<RemoteActions<M>>((method, args) =>
          node.callTo(nodeId, name, method, args, callOptions),
        );
      },
      all(callOptions?: CallOptions) {
        assertLive();

        return actionProxy<RemoteAll<M>>((method, args) =>
          node.callAll(name, method, args, callOptions),
        );
      },
    },
  );

  const control = {
    remote,

    ready(waitOptions: WaitOptions = {}) {
      const call = new AbortController();

      return withTimeout(
        current({ signal: call.signal }),
        {
          timeout: waitOptions.timeout,
          signal: [...toArray(waitOptions.signal), closed.signal],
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
}

function obtain<T>(node: Node, name: string, feeds: WeakMap<Node, Feed<T>>) {
  let feed = feeds.get(node);

  if (feed === undefined) {
    feed = createFeed<T>(node, name, sharedTopic(name));
    feeds.set(node, feed);
    feed.start();
  }

  return feed;
}

function open<T>(
  node: Node,
  feed: Feed<T>,
  options: FollowOptions,
  feeds: WeakMap<Node, Feed<T>>,
) {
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
}
