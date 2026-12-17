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
import { SwarmError } from "./errors.ts";
import { reportError } from "./events.ts";
import { createReplica } from "./replica.ts";
import {
  handoverMethod,
  isSnapshot,
  sharedTopic,
  snapshotReply,
} from "./store.ts";
import type { Delta, StateOp } from "./delta.ts";
import type { Revision, Snapshot } from "./store.ts";
import type { Replica } from "./replica.ts";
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
  merge?: (base: T, others: readonly T[]) => T,
): ServiceOptions<M> & { state: () => StateApi<T> } {
  const topic = sharedTopic(name);

  let replica: Replica<T> | undefined;
  let host: Node | undefined;
  let wasSole = false;
  let publish: ((snapshot?: boolean) => void) | undefined;
  let active: StateApi<T> | undefined;
  let frame: ((since: number | null) => Snapshot<T> | Delta | null) | undefined;
  let finalize: (() => void) | undefined;
  let final: Revision<T> | undefined;

  const ensureReplica = (node: Node) => {
    if (replica === undefined) {
      replica = createReplica<T>(node, name);
    }

    return replica;
  };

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

  const prime = async (node: Node) => {
    const current = ensureReplica(node);

    if (current.revision !== undefined) {
      return;
    }

    const owner = node.instances
      .instances(name)
      .some((instance) => instance.meta.phase === "owner");

    if (!owner) {
      return;
    }

    await current.sync();
  };

  const teardown = () => {
    finalize?.();
    wasSole = false;
    publish = undefined;
    active = undefined;
    frame = undefined;
  };

  const collectBase = async (node: Node): Promise<Revision<T> | undefined> => {
    const byVersion = new Map<
      number,
      { nodeId: string; version: number; value: T }
    >();

    const offer = (nodeId: string, version: number, value: T) => {
      const existing = byVersion.get(version);

      if (existing === undefined || nodeId < existing.nodeId) {
        byVersion.set(version, { nodeId, version, value });
      }
    };

    const current = replica?.revision;
    const local =
      current === undefined
        ? final
        : final === undefined || current.version > final.version
          ? current
          : final;

    if (local !== undefined) {
      offer(node.nodeId, local.version, local.value);
    }

    const peers = node.instances
      .instances(name)
      .filter((instance) => instance.nodeId !== node.nodeId);

    const replies = await Promise.allSettled(
      peers.map((instance) =>
        node.callTo(instance.nodeId, name, handoverMethod, [null], {
          timeout: 200,
        }),
      ),
    );

    for (let i = 0; i < replies.length; i++) {
      const reply = replies[i];
      const peer = peers[i];

      if (reply.status === "fulfilled" && isSnapshot(reply.value)) {
        offer(peer.nodeId, reply.value.version, reply.value.value as T);
      }
    }

    const candidates = [...byVersion.values()].sort(
      (a, b) => a.version - b.version,
    );

    if (candidates.length === 0) {
      return undefined;
    }

    const winner = candidates[candidates.length - 1];

    if (merge === undefined || candidates.length === 1) {
      return { version: winner.version, value: winner.value };
    }

    try {
      const merged = merge(
        winner.value,
        candidates.slice(0, -1).map((candidate) => candidate.value),
      );

      if (Object.is(merged, winner.value)) {
        return { version: winner.version, value: winner.value };
      }

      assertEncodable(merged);

      return { version: stamp(winner.version), value: merged };
    } catch (error) {
      reportError(node.events, error);

      return { version: winner.version, value: winner.value };
    }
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
      event.instance.meta.phase === "owner"
    ) {
      const current = replica;

      if (current !== undefined && current.revision === undefined) {
        void current.sync();
      }
    }

    wasSole = sole();

    if (!before && wasSole) {
      publish?.(true);
    }
  };

  const setup = async ({ node }: { node: Node }) => {
    const currentReplica = ensureReplica(node);
    let current: Revision<T>;
    let published: Revision<T>;
    let force = true;
    let scheduled = false;

    const collected = resetState ? undefined : await collectBase(node);
    const base = collected !== undefined ? collected : currentReplica.revision;

    if (base !== undefined && !resetState) {
      current = base;
      published = current;
    } else {
      const value = await initial();
      const latest = currentReplica.revision;

      current = {
        version: latest === undefined ? stamp(0) : stamp(latest.version),
        value,
      };
      published = current;
    }

    assertEncodable(current.value);

    const flush = () => {
      scheduled = false;

      if (publish !== emit || !node.isOpen) {
        return;
      }

      if (force) {
        force = false;
        published = current;

        node.publish(topic, {
          version: published.version,
          value: published.value,
        } satisfies Snapshot<T>);

        return;
      }

      if (published === current) {
        return;
      }

      const ops = diffState(published.value, current.value);

      if (ops.length === 0) {
        return;
      }

      const since = published.version;
      published = current;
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

        return current.value;
      },
      set: (next) => {
        ownedState();

        if (Object.is(current.value, next)) {
          return;
        }

        assertChange(current.value, next);
        current = { version: stamp(current.version), value: next };
        publish?.();
      },
      update: (updater) => {
        state.set(updater(current.value));
      },
    };

    active = state;
    frame = (since) => snapshotReply(currentReplica.revision, published, since);
    finalize = () => {
      if (publish !== emit) {
        return;
      }

      final = current;
    };

    return (await buildMethods(node, state)) as M;
  };

  return {
    name,
    requires,
    stateful: true,
    prime,
    setup,
    snapshot: (since) => {
      if (frame !== undefined) {
        return frame(since);
      }

      if (final === undefined) {
        throw new SwarmError(
          "rejected",
          "NOT_OWNER",
          `service ${name} is not the state owner`,
          false,
        );
      }

      return snapshotReply(undefined, final, since);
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
          instance.meta.phase === "owner" && instance.nodeId !== node.nodeId,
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
      const currentReplica = ensureReplica(node);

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

        currentReplica.receive(input);
      });

      return () => {
        unwatch();
        unsubscribe();

        currentReplica.close();
        replica = undefined;

        host = undefined;
        wasSole = false;
        publish = undefined;
        active = undefined;
      };
    },
  };
}
