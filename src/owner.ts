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

import { eventlite } from "eventlite.js";
import { assertEncodable } from "./codec.ts";
import { diffState } from "./delta.ts";
import { SwarmError, isRetriable } from "./errors.ts";
import { reportError, rethrowAsync } from "./events.ts";
import { sharedTopic } from "./feed.ts";
import { createService } from "./service.ts";
import { createStore, snapshotMethod, snapshotReply } from "./store.ts";
import type { Delta, StateOp } from "./delta.ts";
import type { Snapshot } from "./store.ts";
import type { CallContext, Methods } from "./local.ts";
import type { Node } from "./node.ts";
import type { WatchEvent } from "./registry.ts";
import type { Service, ServiceEvents, ServiceStatus } from "./service.ts";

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

export type StatefulService<T, M extends Methods = Methods> = Omit<
  Service<M>,
  "attach"
> & {
  readonly state: StateApi<T>;
  attach(node: Node): Promise<StatefulService<T, M>>;
};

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
): StatefulService<T, M> {
  const topic = sharedTopic(name);
  const candidate = `${topic}:candidate`;
  const events = eventlite<ServiceEvents>({
    isolate: { onError: rethrowAsync },
  });
  const candidates = new Map<string, number>();
  const owners = new Map<string, number>();
  const providers = new Map<string, Set<string>>();

  let host: Node | undefined;
  let phase: ServiceStatus = "idle";
  let running = false;
  let registered = false;
  let starting = false;
  let booting = false;
  let startup = 0;
  let asserted = false;
  let candidateMethods: Methods | undefined;
  let publish: ((snapshot?: boolean) => void) | undefined;
  const store = createStore<T>();
  let unsubscribes: Array<() => void> = [];
  let active: StateApi<T> | undefined;

  const inner = createService<M>({
    name,
    meta: () => ({ startup }),
    setup: async ({ node }) => {
      let current!: T;
      let version = 0;
      let dirty = false;
      let scheduled = false;
      let sent = false;
      let baseline: T | undefined;
      let prepared: { from: T; to: T; ops: StateOp[] } | undefined;

      if (store.raw !== undefined && !resetState) {
        current = store.raw;
        version = store.version;
      } else {
        current = await initial();
        version =
          store.raw === undefined
            ? Date.now()
            : Math.max(Date.now(), store.version + 1);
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
          version = Math.max(Date.now(), version + 1);
          node.publish(topic, { version, value: current } satisfies Snapshot<T>);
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

        const since = version;

        version = Math.max(Date.now(), version + 1);
        baseline = current;
        node.publish(topic, { version, since, ops } satisfies Delta);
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

      const owned = () => {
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
          owned();

          return current;
        },
        set: (next) => {
          owned();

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

      const methods = await buildMethods(node, state);

      methods[snapshotMethod] = (_ctx: CallContext, since?: unknown) =>
        snapshotReply(
          store,
          version,
          baseline === undefined ? current : baseline,
          typeof since === "number" ? since : null,
        );

      return methods as M;
    },
  });

  const better = (nodeId: string, rank: number) => {
    const id = host?.nodeId;

    return (
      id !== undefined && (rank < startup || (rank === startup && nodeId < id))
    );
  };

  const best = () => {
    let winner: { nodeId: string; startup: number } | undefined;

    for (const [nodeId, rank] of candidates) {
      if (
        winner === undefined ||
        rank < winner.startup ||
        (rank === winner.startup && nodeId < winner.nodeId)
      ) {
        winner = { nodeId, startup: rank };
      }
    }

    return winner;
  };

  const present = () => {
    for (const entries of providers.values()) {
      if (entries.size === 0) {
        return false;
      }
    }

    return true;
  };

  const teardown = () => {
    publish = undefined;
    active = undefined;
    inner.detach();
  };

  const refresh = () => {
    const node = host;

    if (node === undefined || !running) {
      return;
    }

    const settle = (failure: unknown) => {
      if (host !== node || !node.isOpen) {
        return;
      }

      const error =
        failure instanceof Error ? failure : new Error(String(failure));

      if (!isRetriable(error)) {
        reportError(node.events, error);
      }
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

  const stepDown = () => {
    if (!registered) {
      return;
    }

    registered = false;
    asserted = false;
    phase = "waiting";
    teardown();
  };

  const win = async (node: Node) => {
    if (registered || starting) {
      return;
    }

    starting = true;

    try {
      await inner.attach(node);

      if (host !== node || !running) {
        return;
      }

      if (!present()) {
        teardown();
        return;
      }

      registered = true;
      asserted = false;
      phase = "ready";
      evaluate();
    } catch (error) {
      if (
        !(error instanceof SwarmError && error.code === "SERVICE_DUPLICATE")
      ) {
        reportError(node.events, error);

        if (candidateMethods !== undefined && candidates.delete(node.nodeId)) {
          node.unregister(candidate, candidateMethods);
        }

        teardown();
        phase = "waiting";
        queueMicrotask(() => evaluate());
      }
    } finally {
      starting = false;
    }
  };

  const evaluate = () => {
    const node = host;

    if (node === undefined || !running || !node.isOpen) {
      return;
    }

    if (owners.size > 0) {
      if (!registered) {
        return;
      }

      if (!owners.has(node.nodeId)) {
        stepDown();
        return;
      }

      if (owners.size > 1) {
        asserted = false;

        for (const [nodeId, rank] of owners) {
          if (nodeId !== node.nodeId && better(nodeId, rank)) {
            stepDown();
            return;
          }
        }

        return;
      }

      if (!asserted) {
        asserted = true;
        publish?.(true);
      }

      return;
    }

    if (registered) {
      stepDown();
      return;
    }

    const winner = best();

    if (winner !== undefined && winner.nodeId === node.nodeId) {
      void win(node);
    }
  };

  const track = (target: Map<string, number>, event: WatchEvent) => {
    const { nodeId, meta } = event.instance;

    if (event.type === "up") {
      target.set(
        nodeId,
        typeof meta?.startup === "number"
          ? meta.startup
          : Number.POSITIVE_INFINITY,
      );

      if (
        target === owners &&
        nodeId !== host?.nodeId &&
        store.raw === undefined
      ) {
        refresh();
      }
    } else {
      target.delete(nodeId);
    }

    evaluate();
  };

  const participate = (node: Node, refresh = true) => {
    const methods = candidateMethods;

    if (methods === undefined) {
      return;
    }

    if (!present()) {
      if (candidates.delete(node.nodeId)) {
        node.unregister(candidate, methods);
      }

      stepDown();

      if (refresh) {
        evaluate();
      }

      return;
    }

    if (!candidates.has(node.nodeId)) {
      node.register(candidate, methods, { startup });
      candidates.set(node.nodeId, startup);
    }

    if (refresh) {
      evaluate();
    }
  };

  const start = (node: Node) => {
    running = true;
    phase = "waiting";
    startup = node.startup;
    candidates.clear();
    owners.clear();
    providers.clear();
    candidateMethods = {};

    booting = true;

    const dependencies = requires.flatMap((dependency) => {
      const entries = new Set<string>();

      providers.set(dependency, entries);

      const observe = (event: WatchEvent) => {
        if (event.type === "up") {
          entries.add(event.instance.nodeId);
        } else {
          entries.delete(event.instance.nodeId);
        }

        if (!booting) {
          participate(node);
        }
      };

      return [
        node.watch(dependency, observe),
        node.watch(`${sharedTopic(dependency)}:candidate`, observe),
      ];
    });

    unsubscribes = [
      ...dependencies,
      node.watch(candidate, (event) => {
        if (event.instance.nodeId !== node.nodeId) {
          track(candidates, event);
        }
      }),
      node.watch(name, (event) => track(owners, event)),
      node.subscribe(topic, (input) => {
        if (active !== undefined) {
          return;
        }

        if (store.apply(input) === "gap") {
          refresh();
        }
      }),
      node.events.on("close", () => dispose()),
    ];

    booting = false;

    participate(node, false);
  };

  const dispose = () => {
    if (!running) {
      return;
    }

    running = false;

    for (const unsubscribe of unsubscribes) {
      unsubscribe();
    }

    unsubscribes = [];
    candidates.clear();
    owners.clear();
    providers.clear();
    asserted = false;
    publish = undefined;
    active = undefined;
    store.reset();

    registered = false;
    inner.detach();

    const node = host;
    const methods = candidateMethods;

    candidateMethods = undefined;
    host = undefined;
    phase = "idle";

    if (node !== undefined && node.isOpen && methods !== undefined) {
      node.unregister(candidate, methods);
    }
  };

  const service: StatefulService<T, M> = {
    name,
    events,
    get node() {
      return host;
    },
    get status() {
      return phase;
    },
    get state() {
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
    async attach(node) {
      if (host !== undefined) {
        throw new SwarmError(
          "rejected",
          "SERVICE_ATTACHED",
          `service ${name} is already attached`,
          false,
        );
      }

      if (!node.isOpen) {
        throw new SwarmError(
          "rejected",
          "CLOSED",
          node.isClosed ? "node is closed" : "node is draining",
          false,
        );
      }

      if (node.has(name)) {
        throw new SwarmError(
          "rejected",
          "SERVICE_DUPLICATE",
          `service ${name} is already registered`,
          false,
        );
      }

      if (node.passive === "leaf") {
        throw new SwarmError(
          "rejected",
          "STATEFUL_ON_LEAF",
          `stateful service ${name} cannot attach to a leaf node`,
          false,
        );
      }

      host = node;
      start(node);

      const winner = best();

      if (
        winner !== undefined &&
        winner.nodeId === node.nodeId &&
        owners.size === 0
      ) {
        starting = true;

        try {
          await inner.attach(node);

          if (host !== node) {
            return service;
          }

          if (present()) {
            registered = true;
            asserted = false;
            phase = "ready";
            evaluate();
          } else {
            teardown();
          }
        } catch (error) {
          if (
            !(error instanceof SwarmError && error.code === "SERVICE_DUPLICATE")
          ) {
            dispose();
            throw error;
          }
        } finally {
          starting = false;
        }
      }

      events.emit("attached", node);

      return service;
    },
    detach() {
      const attached = host !== undefined;

      dispose();

      if (attached) {
        events.emit("detached");
      }
    },
  };

  return service;
}
