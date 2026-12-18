/*
 * registry.ts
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
import { rethrowAsync } from "./events.ts";
import { isObject } from "./object.ts";
import type { Epoch } from "./epoch.ts";

export type InstancePhase = "candidate" | "owner";

export type InstanceMeta = {
  readonly stateful: boolean;
  readonly startup: number;
  readonly phase: InstancePhase;
};

export type Instance = {
  readonly service: string;
  readonly nodeId: string;
  readonly meta: InstanceMeta;
};

export interface WatchEvent {
  type: "up" | "down";
  instance: Instance;
}

export type WatchHandler = (event: WatchEvent) => void;

export interface Observable {
  watch(handler: WatchHandler): () => void;
  watch(service: string, handler: WatchHandler): () => void;
}

export interface InstanceView extends Observable {
  instances(service?: string): Instance[];
}

export type Source = object;

type Entry = {
  claims: Map<Source, Instance>;
};

const up = Symbol("up");
const down = Symbol("down");

export type RegistryEvents = {
  [up]: (instance: Instance) => void;
  [down]: (instance: Instance) => void;
  [service: string]: (event: WatchEvent) => void;
};

function phaseRank(phase: InstancePhase) {
  return phase === "owner" ? 1 : 0;
}

function stronger(candidate: Instance, current: Instance) {
  const phase = phaseRank(candidate.meta.phase) - phaseRank(current.meta.phase);

  if (phase !== 0) {
    return phase > 0;
  }

  const startup = candidate.meta.startup - current.meta.startup;

  return startup > 0;
}

export class Registry implements InstanceView {
  private readonly table = new Map<string, Map<string, Entry>>();
  private readonly events = eventlite<RegistryEvents>({
    allowDuplicate: true,
    isolate: { onError: (error) => this.onError(error) },
  });
  private readonly onError: (error: unknown) => void;
  private readonly sourceWatchers = new Map<
    Source,
    Array<{ service?: string; handler: WatchHandler }>
  >();
  private readonly drained = new Set<Source>();
  private readonly epoch: Epoch;

  constructor(epoch: Epoch, onError: (error: unknown) => void = rethrowAsync) {
    this.epoch = epoch;
    this.onError = onError;

    this.epoch.signal.addEventListener("abort", () => this.teardown(), {
      once: true,
    });
  }

  assert(
    source: Source,
    service: string,
    nodeId: string,
    meta: InstanceMeta,
  ): Instance {
    this.checkOpen();

    let bucket = this.table.get(service);
    let entry = bucket?.get(nodeId);
    const previousClaim = entry?.claims.get(source);

    if (previousClaim !== undefined && sameMeta(previousClaim.meta, meta)) {
      return previousClaim;
    }

    if (previousClaim === undefined && this.drained.has(source)) {
      throw new SwarmError("rejected", "CLOSED", "node is draining", false);
    }

    const before = this.current(service, nodeId);
    const instance: Instance = { service, nodeId, meta };

    if (bucket === undefined) {
      bucket = new Map();
      this.table.set(service, bucket);
    }

    if (entry === undefined) {
      entry = { claims: new Map() };
      bucket.set(nodeId, entry);
    }

    entry.claims.set(source, instance);
    this.emitSource(source, { type: "up", instance });

    const after = this.current(service, nodeId);

    if (after !== undefined && this.changed(before, after)) {
      this.emitGlobal({ type: "up", instance: after });
    }

    return instance;
  }

  retract(
    source: Source,
    service: string,
    nodeId: string,
  ): Instance | undefined {
    const bucket = this.table.get(service);
    const entry = bucket?.get(nodeId);
    const previousClaim = entry?.claims.get(source);

    if (entry === undefined || previousClaim === undefined) {
      return undefined;
    }

    const before = this.current(service, nodeId);

    entry.claims.delete(source);
    this.emitSource(source, { type: "down", instance: previousClaim });

    if (entry.claims.size === 0) {
      bucket!.delete(nodeId);

      if (bucket!.size === 0) {
        this.table.delete(service);
      }
    }

    const after = this.current(service, nodeId);

    if (before !== undefined) {
      if (after === undefined) {
        this.emitGlobal({ type: "down", instance: before });
      } else if (this.changed(before, after)) {
        this.emitGlobal({ type: "up", instance: after });
      }
    }

    return previousClaim;
  }

  forget(source: Source) {
    for (const [service, bucket] of [...this.table]) {
      for (const [nodeId, entry] of [...bucket]) {
        if (entry.claims.has(source)) {
          this.retract(source, service, nodeId);
        }
      }
    }
  }

  drain(source: Source) {
    this.drained.add(source);
  }

  instances(service?: string): Instance[] {
    const result: Instance[] = [];

    if (service !== undefined) {
      for (const nodeId of this.table.get(service)?.keys() ?? []) {
        const instance = this.current(service, nodeId);

        if (instance !== undefined) {
          result.push(instance);
        }
      }

      return result;
    }

    for (const [serviceName, bucket] of this.table) {
      for (const nodeId of bucket.keys()) {
        const instance = this.current(serviceName, nodeId);

        if (instance !== undefined) {
          result.push(instance);
        }
      }
    }

    return result;
  }

  from(source: Source, service?: string): Instance[] {
    const result: Instance[] = [];

    const collect = (bucket: Map<string, Entry> | undefined) => {
      for (const entry of bucket?.values() ?? []) {
        const instance = entry.claims.get(source);

        if (instance !== undefined) {
          result.push(instance);
        }
      }
    };

    if (service !== undefined) {
      collect(this.table.get(service));
    } else {
      for (const bucket of this.table.values()) {
        collect(bucket);
      }
    }

    return result;
  }

  watch(handler: WatchHandler): () => void;
  watch(service: string, handler: WatchHandler): () => void;
  watch(service: string | WatchHandler, handler?: WatchHandler) {
    this.checkOpen();

    if (typeof service === "function") {
      const handler2 = service;
      const offUp = this.events.on(up, (instance) =>
        this.notify(handler2, { type: "up", instance }),
      );
      const offDown = this.events.on(down, (instance) =>
        this.notify(handler2, { type: "down", instance }),
      );

      for (const instance of this.instances()) {
        this.notify(handler2, { type: "up", instance });
      }

      return () => {
        offUp();
        offDown();
      };
    }

    if (handler === undefined) {
      throw new SwarmError("rejected", "REJECTED", "watch handler is required");
    }

    const off = this.events.on(service, (event) => this.notify(handler, event));

    for (const instance of this.instances(service)) {
      this.notify(handler, { type: "up", instance });
    }

    return off;
  }

  watchSource(source: Source, handler: WatchHandler): () => void;
  watchSource(
    source: Source,
    service: string,
    handler: WatchHandler,
  ): () => void;
  watchSource(
    source: Source,
    service: string | WatchHandler,
    handler?: WatchHandler,
  ) {
    this.checkOpen();

    let watchers = this.sourceWatchers.get(source);

    if (watchers === undefined) {
      watchers = [];
      this.sourceWatchers.set(source, watchers);
    }

    const entry: { service?: string; handler: WatchHandler } =
      typeof service === "function"
        ? { handler: service }
        : { service, handler: handler! };

    watchers.push(entry);

    const scoped = entry.service === undefined ? undefined : entry.service;

    for (const instance of this.from(source, scoped)) {
      this.notify(entry.handler, { type: "up", instance });
    }

    return () => {
      const index = watchers!.indexOf(entry);

      if (index >= 0) {
        watchers!.splice(index, 1);
      }

      if (watchers!.length === 0) {
        this.sourceWatchers.delete(source);
      }
    };
  }

  close() {
    this.epoch.abort();
  }

  private notify(handler: WatchHandler, event: WatchEvent) {
    try {
      handler(event);
    } catch (error) {
      this.onError(error);
    }
  }

  private emitGlobal(event: WatchEvent) {
    if (event.type === "up") {
      this.events.emit(up, event.instance);
    } else {
      this.events.emit(down, event.instance);
    }

    this.events.emit(event.instance.service, event);
  }

  private emitSource(source: Source, event: WatchEvent) {
    const watchers = this.sourceWatchers.get(source);

    if (watchers === undefined) {
      return;
    }

    for (const watcher of [...watchers]) {
      if (
        watcher.service === undefined ||
        watcher.service === event.instance.service
      ) {
        this.notify(watcher.handler, event);
      }
    }
  }

  private current(service: string, nodeId: string): Instance | undefined {
    const claims = this.table.get(service)?.get(nodeId)?.claims;

    if (claims === undefined) {
      return undefined;
    }

    let winner: Instance | undefined;

    for (const candidate of claims.values()) {
      if (winner === undefined || stronger(candidate, winner)) {
        winner = candidate;
      }
    }

    return winner;
  }

  private changed(before: Instance | undefined, after: Instance) {
    return before === undefined || !sameMeta(before.meta, after.meta);
  }

  private teardown() {
    const instances = this.instances();

    for (const bucket of this.table.values()) {
      for (const entry of bucket.values()) {
        for (const [source, instance] of entry.claims) {
          this.emitSource(source, { type: "down", instance });
        }
      }
    }

    for (const instance of instances) {
      this.emitGlobal({ type: "down", instance });
    }

    this.table.clear();
    this.events.removeAllListeners();
    this.sourceWatchers.clear();
    this.drained.clear();
  }

  private checkOpen() {
    if (!this.epoch.live) {
      throw new SwarmError("rejected", "CLOSED", "registry is closed", false);
    }
  }
}

export function isInstanceMeta(value: unknown): value is InstanceMeta {
  if (!isObject(value)) {
    return false;
  }

  const meta = value as Partial<InstanceMeta>;

  return (
    typeof meta.stateful === "boolean" &&
    typeof meta.startup === "number" &&
    Number.isSafeInteger(meta.startup) &&
    (meta.phase === "candidate" || meta.phase === "owner")
  );
}

export function sameMeta(a: InstanceMeta, b: InstanceMeta) {
  return (
    a === b ||
    (a.stateful === b.stateful &&
      a.startup === b.startup &&
      a.phase === b.phase)
  );
}
