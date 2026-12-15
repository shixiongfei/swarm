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
import { isObject } from "./object.ts";
import { createEpoch } from "./epoch.ts";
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

const up = Symbol("up");
const down = Symbol("down");

export type RegistryEvents = {
  [up]: (instance: Instance) => void;
  [down]: (instance: Instance) => void;
  [service: string]: (event: WatchEvent) => void;
};

export interface Observable {
  watch(handler: WatchHandler): () => void;
  watch(service: string, handler: WatchHandler): () => void;
}

export class Registry implements Observable {
  private readonly table = new Map<string, Map<string, Instance>>();
  private readonly events = eventlite<RegistryEvents>({
    allowDuplicate: true,
    isolate: true,
  });
  private draining = false;
  private readonly epoch: Epoch;

  constructor(epoch?: Epoch) {
    this.epoch = epoch !== undefined ? epoch : createEpoch();

    this.epoch.signal.addEventListener("abort", () => this.teardown(), {
      once: true,
    });
  }

  drain() {
    this.draining = true;
  }

  add(service: string, nodeId: string, meta: InstanceMeta) {
    this.checkOpen();

    const bucket = this.table.get(service);
    const existing = bucket?.get(nodeId);

    if (existing === undefined && this.draining) {
      throw new SwarmError("rejected", "CLOSED", "node is draining", false);
    }

    if (existing !== undefined && sameMeta(existing.meta, meta)) {
      return existing;
    }

    const instance: Instance = { service, nodeId, meta };

    if (bucket !== undefined) {
      bucket.set(nodeId, instance);
    } else {
      this.table.set(service, new Map([[nodeId, instance]]));
    }

    this.events.emit(up, instance);
    this.events.emit(service, { type: "up", instance });
    return instance;
  }

  remove(service: string, nodeId: string) {
    this.checkOpen();
    return this.evict(service, nodeId);
  }

  lookup(service: string) {
    const bucket = this.table.get(service);
    return bucket === undefined ? [] : [...bucket.values()];
  }

  owned(service: string, nodeId?: string) {
    const bucket = this.table.get(service);

    if (bucket === undefined) {
      return false;
    }

    if (nodeId !== undefined) {
      return bucket.get(nodeId)?.meta.phase === "owner";
    }

    for (const instance of bucket.values()) {
      if (instance.meta.phase === "owner") {
        return true;
      }
    }

    return false;
  }

  has(service: string, nodeId?: string) {
    const bucket = this.table.get(service);

    if (bucket === undefined) {
      return false;
    }

    if (nodeId === undefined) {
      return true;
    }

    return bucket.has(nodeId);
  }

  snapshot() {
    const instances: Instance[] = [];

    for (const bucket of this.table.values()) {
      for (const instance of bucket.values()) {
        instances.push(instance);
      }
    }

    return instances;
  }

  registrations(nodeId: string) {
    return this.snapshot().filter((instance) => instance.nodeId === nodeId);
  }

  watch(handler: WatchHandler): () => void;
  watch(service: string, handler: WatchHandler): () => void;
  watch(service: string | WatchHandler, handler?: WatchHandler) {
    this.checkOpen();

    if (typeof service === "function") {
      return this.watchAll(service);
    }

    if (handler === undefined) {
      throw new SwarmError("rejected", "REJECTED", "watch handler is required");
    }

    return this.watchService(service, handler);
  }

  drop(nodeId: string) {
    this.checkOpen();

    for (const instance of this.snapshot()) {
      if (instance.nodeId === nodeId) {
        this.remove(instance.service, nodeId);
      }
    }
  }

  close() {
    this.epoch.abort();
  }

  private teardown() {
    for (const instance of this.snapshot()) {
      this.evict(instance.service, instance.nodeId);
    }

    this.events.removeAllListeners();
  }

  private watchAll(handler: WatchHandler) {
    const unsubscribes = [
      this.events.on(up, (instance) => {
        handler({ type: "up", instance });
      }),
      this.events.on(down, (instance) => {
        handler({ type: "down", instance });
      }),
    ];

    for (const instance of this.snapshot()) {
      try {
        handler({ type: "up", instance });
      } catch (err) {
        // An observer must never break the caller.
      }
    }

    return () => {
      for (const unsubscribe of unsubscribes) {
        unsubscribe();
      }
    };
  }

  private watchService(service: string, handler: WatchHandler) {
    const unsubscribe = this.events.on(service, handler);

    for (const instance of this.lookup(service)) {
      try {
        handler({ type: "up", instance });
      } catch (err) {
        // An observer must never break the caller.
      }
    }

    return unsubscribe;
  }

  private evict(service: string, nodeId: string) {
    const bucket = this.table.get(service);

    if (bucket === undefined) {
      return;
    }

    const instance = bucket.get(nodeId);

    if (instance === undefined) {
      return;
    }

    bucket.delete(nodeId);

    if (bucket.size === 0) {
      this.table.delete(service);
    }

    this.events.emit(down, instance);
    this.events.emit(service, { type: "down", instance });
    return instance;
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
