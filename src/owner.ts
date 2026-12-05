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
import { SwarmError } from "./errors.ts";
import { reportError, rethrowAsync } from "./events.ts";
import { isSnapshot, sharedTopic } from "./feed.ts";
import { createService } from "./service.ts";
import type { Snapshot } from "./feed.ts";
import type { CallContext, Methods } from "./local.ts";
import type { Node } from "./node.ts";
import type { WatchEvent } from "./registry.ts";
import type { Service, ServiceEvents, ServiceState } from "./service.ts";

export type StateApi<T> = {
  get(): T;
  set(next: T): void;
  update(updater: (previous: T) => T): void;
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
): Service<M> {
  const topic = sharedTopic(name);
  const candidate = `${topic}:candidate`;
  const events = eventlite<ServiceEvents>({
    isolate: { onError: rethrowAsync },
  });
  const candidates = new Map<string, number>();
  const owners = new Map<string, number>();

  let host: Node | undefined;
  let phase: ServiceState = "idle";
  let running = false;
  let registered = false;
  let starting = false;
  let startup = 0;
  let asserted = false;
  let candidateMethods: Methods | undefined;
  let publish: (() => void) | undefined;
  let cached: Snapshot<T> | undefined;
  let unsubscribes: Array<() => void> = [];

  const inner = createService<M>({
    name,
    meta: () => ({ startup }),
    setup: async ({ node }) => {
      let current!: T;
      let version = 0;

      if (cached !== undefined) {
        current = cached.value;
        version = cached.version;
      } else {
        current = await initial();
        version = Date.now();
      }

      publish = () => {
        version = Math.max(Date.now(), version + 1);
        node.publish(topic, {
          version,
          value: current,
        } satisfies Snapshot<T>);
      };

      const state: StateApi<T> = {
        get: () => current,
        set: (next) => {
          current = next;
          publish?.();
        },
        update: (updater) => {
          state.set(updater(current));
        },
      };

      const methods = await buildMethods(node, state);

      methods["$snapshot"] = () => ({ version, value: current });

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

  const stepDown = () => {
    if (!registered) {
      return;
    }

    registered = false;
    asserted = false;
    publish = undefined;
    phase = "waiting";
    inner.detach();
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

      registered = true;
      asserted = false;
      phase = "ready";
      evaluate();
    } catch (error) {
      if (
        !(error instanceof SwarmError && error.code === "SERVICE_DUPLICATE")
      ) {
        reportError(node.events, error);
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
        publish?.();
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
    } else {
      target.delete(nodeId);
    }

    evaluate();
  };

  const start = (node: Node) => {
    running = true;
    phase = "waiting";
    startup = node.startup;
    candidates.clear();
    owners.clear();
    candidateMethods = {};

    unsubscribes = [
      node.watch(candidate, (event) => {
        if (event.instance.nodeId !== node.nodeId) {
          track(candidates, event);
        }
      }),
      node.watch(name, (event) => track(owners, event)),
      node.subscribe(topic, (input) => {
        if (
          isSnapshot(input) &&
          (cached === undefined || input.version > cached.version)
        ) {
          cached = input as Snapshot<T>;
        }
      }),
      node.events.on("close", () => dispose()),
    ];

    node.register(candidate, candidateMethods, { startup });
    candidates.set(node.nodeId, startup);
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
    asserted = false;
    publish = undefined;
    cached = undefined;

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

  const service: Service<M> = {
    name,
    events,
    get node() {
      return host;
    },
    get state() {
      return phase;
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

          registered = true;
          asserted = false;
          phase = "ready";
          evaluate();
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
