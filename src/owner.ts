/*
 * owner.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { assertEncodable } from "./codec.ts";
import { diffState } from "./delta.ts";
import { SwarmError, isRetriable } from "./errors.ts";
import { reportError } from "./events.ts";
import { sharedTopic } from "./feed.ts";
import { createStore, snapshotMethod, snapshotReply } from "./store.ts";
import type { Delta, StateOp } from "./delta.ts";
import type { Revision, Snapshot } from "./store.ts";
import type { CallContext, Methods } from "./nodelocal.ts";
import type { Node } from "./node.ts";
import type { WatchEvent } from "./registry.ts";
import type { ServiceOptions } from "./service.ts";

export type StateApi<T> = {
  get(): T;
  set(next: T): void;
  update(updater: (previous: T) => T): void;
};

function assertChange<T>(previous: T, next: T): StateOp[] {
  const ops = diffState(previous, next);

  for (const op of ops) {
    if (op[0] === "set" || op[0] === "push") {
      assertEncodable(op[2]);
    }
  }

  return ops;
}

function stamp(from: number) {
  return Math.max(Date.now(), from + 1);
}

export function createOwnerService<T, M extends Methods>(
  name: string,
  initial: () => T | Promise<T>,
  buildMethods: (
    node: Node,
    state: StateApi<T>,
  ) => Promise<
    Record<string, (ctx: CallContext, ...args: unknown[]) => unknown>
  >,
  requires: string[] = [],
  resetState = false,
): ServiceOptions<M> & { state: () => StateApi<T> } {
  const topic = sharedTopic(name);
  const store = createStore<T>();

  let host: Node | undefined;
  let wasSole = false;
  let publish: ((snapshot?: boolean) => void) | undefined;
  let active: StateApi<T> | undefined;
  let frame: ((since: number | null) => Snapshot<T> | Delta | null) | undefined;

  const best = (node: Node) => {
    let winner: { nodeId: string; startup: number } | undefined;

    for (const instance of node.instances.instances(name)) {
      const { nodeId, meta } = instance;

      if (
        winner === undefined ||
        meta.startup < winner.startup ||
        (meta.startup === winner.startup && nodeId < winner.nodeId)
      ) {
        winner = { nodeId, startup: meta.startup };
      }
    }

    return winner;
  };

  const report = (node: Node, failure: unknown) => {
    if (isRetriable(failure)) {
      return;
    }

    reportError(
      node.events,
      failure instanceof Error ? failure : new Error(String(failure)),
    );
  };

  const refresh = () => {
    const node = host;

    if (node === undefined || !node.isOpen) {
      return;
    }

    const settle = (failure: unknown) => {
      if (host !== node || !node.isOpen) {
        return;
      }

      report(node, failure);
    };

    try {
      node.call(name, snapshotMethod).then((snapshot) => {
        if (host === node) {
          store.apply(snapshot);
        }
      }, settle);
    } catch (error) {
      settle(error);
    }
  };

  const prime = async (node: Node) => {
    if (store.raw !== undefined) {
      return;
    }

    const owner = node
      .instances.instances(name)
      .some((instance) => instance.meta.phase === "owner");

    if (!owner) {
      return;
    }

    try {
      store.apply(await node.call(name, snapshotMethod));
    } catch (failure) {
      report(node, failure);
    }
  };

  const teardown = () => {
    wasSole = false;
    publish = undefined;
    active = undefined;
    frame = undefined;
  };

  const sole = () => {
    const node = host;

    if (node === undefined) {
      return false;
    }

    const owners = node.instances
      .instances(name)
      .filter((instance) => instance.meta.phase === "owner");

    return owners.length === 1 && owners[0].nodeId === node.nodeId;
  };

  const track = (event: WatchEvent) => {
    const before = wasSole;

    if (
      event.type === "up" &&
      event.instance.nodeId !== host?.nodeId &&
      event.instance.meta.phase === "owner" &&
      store.raw === undefined
    ) {
      refresh();
    }

    wasSole = sole();

    if (!before && wasSole) {
      publish?.(true);
    }
  };

  const setup = async ({ node }: { node: Node }) => {
    let current!: T;
    let published: Revision<T>;
    let force = true;
    let dirty = false;
    let scheduled = false;

    if (store.raw !== undefined && !resetState) {
      current = store.raw;
      published = { version: store.version, value: current };
    } else {
      current = await initial();
      published = {
        version: store.raw === undefined ? stamp(0) : stamp(store.version),
        value: current,
      };
    }

    assertEncodable(current);

    const flush = () => {
      scheduled = false;

      if (!dirty) {
        return;
      }

      dirty = false;

      if (publish !== emit || !node.isOpen) {
        return;
      }

      if (force) {
        force = false;
        published = { version: stamp(published.version), value: current };
        node.publish(topic, {
          version: published.version,
          value: published.value,
        } satisfies Snapshot<T>);
        return;
      }

      const ops = diffState(published.value, current);

      if (ops.length === 0) {
        return;
      }

      const since = published.version;
      published = { version: stamp(since), value: current };
      node.publish(topic, {
        version: published.version,
        since,
        ops,
      } satisfies Delta);
    };

    const emit = (snapshot = false) => {
      if (snapshot) {
        force = true;
      }

      dirty = true;

      if (scheduled) {
        return;
      }

      scheduled = true;
      queueMicrotask(flush);
    };

    publish = emit;

    const ownedState = () => {
      if (active !== state) {
        throw new SwarmError(
          "rejected",
          "NOT_OWNER",
          `service ${name} is not the state owner`,
          false,
        );
      }
    };

    const state: StateApi<T> = {
      get: () => {
        ownedState();

        return current;
      },
      set: (next) => {
        ownedState();

        if (Object.is(current, next)) {
          return;
        }

        assertChange(current, next);
        current = next;
        publish?.();
      },
      update: (updater) => {
        state.set(updater(current));
      },
    };

    active = state;
    frame = (since) =>
      snapshotReply(
        store.raw === undefined
          ? undefined
          : { version: store.version, value: store.raw },
        published,
        since,
      );

    return (await buildMethods(node, state)) as M;
  };

  return {
    name,
    requires,
    stateful: true,
    prime,
    setup,
    snapshot: (since) => {
      if (frame === undefined) {
        throw new SwarmError(
          "rejected",
          "NOT_OWNER",
          `service ${name} is not the state owner`,
          false,
        );
      }

      return frame(since);
    },
    gate: () => {
      const node = host;

      if (node === undefined) {
        teardown();
        return false;
      }

      const instances = node.instances.instances(name);
      const others = instances.filter(
        (instance) =>
          instance.meta.phase === "owner" &&
          instance.nodeId !== node.nodeId,
      );

      if (instances.length === 0 || others.length > 0) {
        teardown();
        return false;
      }

      if (best(node)?.nodeId === node.nodeId) {
        return true;
      }

      teardown();
      return false;
    },
    state: () => {
      if (active === undefined) {
        throw new SwarmError(
          "rejected",
          "NOT_OWNER",
          `service ${name} is not the state owner`,
          false,
        );
      }

      return active;
    },
    start: (node, recheck) => {
      host = node;
      wasSole = false;
      publish = undefined;
      active = undefined;

      const unwatch = node.watch(name, (event) => {
        track(event);
        recheck();
      });
      const unsubscribe = node.subscribe(topic, (input) => {
        if (active !== undefined) {
          return;
        }

        if (store.apply(input) === "gap") {
          refresh();
        }
      });

      return () => {
        unwatch();
        unsubscribe();

        host = undefined;
        wasSole = false;
        publish = undefined;
        active = undefined;
        store.reset();
      };
    },
  };
}
