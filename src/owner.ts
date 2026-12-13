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
import type { Snapshot } from "./store.ts";
import type { CallContext, Methods } from "./local.ts";
import type { Node } from "./node.ts";
import type { InstancePhase, WatchEvent } from "./registry.ts";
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
  const instances = new Map<
    string,
    { startup: number; phase: InstancePhase }
  >();
  const store = createStore<T>();

  let host: Node | undefined;
  let publish: ((snapshot?: boolean) => void) | undefined;
  let active: StateApi<T> | undefined;
  let frame: ((since: number | null) => Snapshot<T> | Delta | null) | undefined;

  const best = () => {
    let winner: { nodeId: string; startup: number } | undefined;

    for (const [nodeId, entry] of instances) {
      if (
        winner === undefined ||
        entry.startup < winner.startup ||
        (entry.startup === winner.startup && nodeId < winner.nodeId)
      ) {
        winner = { nodeId, startup: entry.startup };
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
      .registrations()
      .some(
        (instance) =>
          instance.service === name && instance.meta.phase === "owner",
      );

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
    publish = undefined;
    active = undefined;
    frame = undefined;
  };

  const sole = () => {
    const owners = [...instances].filter(
      ([, entry]) => entry.phase === "owner",
    );

    return owners.length === 1 && owners[0][0] === host?.nodeId;
  };

  const track = (event: WatchEvent) => {
    const before = sole();
    const { nodeId, meta } = event.instance;

    if (event.type === "up") {
      instances.set(nodeId, { startup: meta.startup, phase: meta.phase });

      if (
        nodeId !== host?.nodeId &&
        meta.phase === "owner" &&
        store.raw === undefined
      ) {
        refresh();
      }
    } else {
      instances.delete(nodeId);
    }

    if (!before && sole() && publish !== undefined) {
      publish(true);
    }
  };

  const setup = async ({ node }: { node: Node }) => {
    let current!: T;
    let published = 0;
    let dirty = false;
    let scheduled = false;
    let sent = false;
    let baseline: T | undefined;
    let prepared: { from: T; to: T; ops: StateOp[] } | undefined;

    if (store.raw !== undefined && !resetState) {
      current = store.raw;
      published = store.version;
    } else {
      current = await initial();
      published =
        store.raw === undefined ? stamp(0) : stamp(store.version);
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

      if (!sent) {
        sent = true;
        baseline = current;
        prepared = undefined;
        published = stamp(published);
        node.publish(topic, {
          version: published,
          value: current,
        } satisfies Snapshot<T>);
        return;
      }

      const ops =
        prepared !== undefined &&
        prepared.from === baseline &&
        prepared.to === current
          ? prepared.ops
          : diffState(baseline, current);

      prepared = undefined;

      if (ops.length === 0) {
        return;
      }

      const since = published;

      published = stamp(published);
      baseline = current;
      node.publish(topic, {
        version: published,
        since,
        ops,
      } satisfies Delta);
    };

    const emit = (snapshot = false) => {
      if (snapshot) {
        sent = false;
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

        prepared = undefined;

        const ops = assertChange(current, next);

        prepared = { from: current, to: next, ops };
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
        store,
        published,
        baseline === undefined ? current : baseline,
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

      if (node === undefined || instances.size === 0) {
        teardown();
        return false;
      }

      const others = [...instances].filter(
        ([nodeId, entry]) =>
          entry.phase === "owner" && nodeId !== node.nodeId,
      );

      if (others.length > 0) {
        teardown();
        return false;
      }

      if (best()?.nodeId === node.nodeId) {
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
      instances.clear();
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
        instances.clear();
        publish = undefined;
        active = undefined;
        store.reset();
      };
    },
  };
}
