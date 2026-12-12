/*
 * service.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { eventlite } from "eventlite.js";
import { SwarmError, toSwarmError } from "./errors.ts";
import { reportError, rethrowAsync } from "./events.ts";
import { sharedTopic } from "./feed.ts";
import type { EventLite } from "eventlite.js";
import type { Methods } from "./local.ts";
import type { Node } from "./node.ts";
import type { MetaData, WatchEvent } from "./registry.ts";

export type ServiceStatus = "idle" | "waiting" | "ready";

export type ServiceEvents = {
  attached: (node: Node) => void;
  detached: () => void;
};

export type SetupOptions = {
  node: Node;
};

export type ServiceOptions<M extends Methods> = {
  name: string;
  requires?: string[];
  meta?: (node: Node) => MetaData | undefined;
  setup: (options: SetupOptions) => M | Promise<M>;
};

export type Service<M extends Methods = Methods> = {
  readonly name: string;
  readonly node: Node | undefined;
  readonly status: ServiceStatus;
  readonly events: EventLite<ServiceEvents>;
  attach(node: Node): Promise<Service<M>>;
  detach(): void;
};

class ServiceImpl<M extends Methods> implements Service<M> {
  readonly name: string;
  readonly events = eventlite<ServiceEvents>({
    isolate: { onError: rethrowAsync },
  });

  private readonly requires: string[];
  private readonly meta: ServiceOptions<M>["meta"];
  private readonly setup: ServiceOptions<M>["setup"];
  private readonly providers = new Map<string, Set<string>>();
  private readonly unsubscribes: Array<() => void> = [];
  private host: Node | undefined;
  private methods: M | undefined;
  private current: ServiceStatus = "idle";
  private registered = false;
  private preparing = false;
  private attaching = false;
  private generation = 0;
  private waiting = false;

  constructor(options: ServiceOptions<M>) {
    this.name = options.name;
    this.requires = options.requires === undefined ? [] : options.requires;
    this.meta = options.meta;
    this.setup = options.setup;

    for (const dependency of this.requires) {
      this.providers.set(dependency, new Set<string>());
    }
  }

  get node() {
    return this.host;
  }

  get status() {
    return this.current;
  }

  async attach(node: Node) {
    if (this.host !== undefined) {
      throw new SwarmError(
        "rejected",
        "SERVICE_ATTACHED",
        `service ${this.name} is already attached`,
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

    if (node.has(this.name)) {
      throw new SwarmError(
        "rejected",
        "SERVICE_DUPLICATE",
        `service ${this.name} is already registered`,
        false,
      );
    }

    this.host = node;
    this.generation += 1;
    this.current = "waiting";
    this.attaching = true;

    for (const providers of this.providers.values()) {
      providers.clear();
    }

    for (const dependency of this.requires) {
      const observe = (event: WatchEvent) => this.observe(dependency, event);

      this.unsubscribes.push(
        node.watch(dependency, observe),
        node.watch(`${sharedTopic(dependency)}:candidate`, observe),
      );
    }

    this.unsubscribes.push(node.events.on("close", () => this.detach()));

    const generation = this.generation;
    let failure;

    this.waiting = true;

    try {
      failure = await this.evaluate();
    } finally {
      this.attaching = false;
      this.waiting = false;
    }

    if (failure !== undefined) {
      throw failure;
    }

    if (this.generation === generation && !this.registered) {
      void this.evaluate();
    }

    if (this.generation === generation) {
      this.events.emit("attached", node);
    }

    return this;
  }

  detach() {
    const node = this.host;
    const methods = this.methods;
    const registered = this.registered;

    this.generation += 1;
    this.methods = undefined;

    if (node === undefined) {
      this.current = "idle";
      return;
    }

    this.host = undefined;
    this.registered = false;

    if (registered && !node.isClosed) {
      node.unregister(this.name, methods);
    }

    for (const unsubscribe of this.unsubscribes) {
      unsubscribe();
    }

    this.unsubscribes.length = 0;
    this.current = "idle";

    if (methods !== undefined) {
      this.dispose(node, methods);
    }

    this.events.emit("detached");
  }

  private observe(dependency: string, event: WatchEvent) {
    const providers = this.providers.get(dependency);

    if (providers === undefined) {
      return;
    }

    if (event.type === "up") {
      providers.add(event.instance.nodeId);
    } else {
      providers.delete(event.instance.nodeId);
    }

    if (this.attaching) {
      return;
    }

    void this.evaluate();
  }

  private present() {
    for (const providers of this.providers.values()) {
      if (providers.size === 0) {
        return false;
      }
    }

    return true;
  }

  private evaluate() {
    const node = this.host;

    if (node === undefined) {
      return undefined;
    }

    if (!this.present()) {
      this.withdraw();
      return undefined;
    }

    return this.serve().then((failure) => {
      if (failure !== undefined && !this.waiting) {
        reportError(node.events, failure);
      }

      return failure;
    });
  }

  private withdraw() {
    const node = this.host;

    if (this.current !== "idle") {
      this.current = "waiting";
    }

    if (!this.registered) {
      return;
    }

    this.registered = false;

    if (node !== undefined && this.methods !== undefined) {
      node.unregister(this.name, this.methods);
    }
  }

  private async serve() {
    const node = this.host;

    if (node === undefined || this.registered || this.preparing) {
      return undefined;
    }

    this.preparing = true;

    const generation = this.generation;
    let failure;

    try {
      let methods = this.methods;

      if (methods === undefined) {
        methods = await this.setup({ node });

        if (this.generation === generation) {
          this.methods = methods;
        } else {
          this.dispose(node, methods);
        }
      }

      if (this.generation === generation && this.present()) {
        if (node.has(this.name)) {
          throw new SwarmError(
            "rejected",
            "SERVICE_DUPLICATE",
            `service ${this.name} is already registered`,
            false,
          );
        }

        node.register(this.name, methods, this.meta?.(node));
        this.registered = true;
        this.current = "ready";
      } else if (this.host !== undefined) {
        this.current = "waiting";
      }
    } catch (err) {
      if (this.generation === generation) {
        failure = this.fail(err);
      }
    } finally {
      this.preparing = false;
    }

    if (!this.registered && this.host !== undefined) {
      void this.evaluate();
    }

    return failure;
  }

  private dispose(node: Node, methods: M) {
    try {
      methods[Symbol.dispose]?.();
    } catch (error) {
      reportError(node.events, error);
    }
  }

  private fail(error: unknown) {
    const failure = toSwarmError(error, "SETUP_FAILED");

    this.detach();

    return failure;
  }
}

export function createService<M extends Methods>(
  options: ServiceOptions<M>,
): Service<M> {
  return new ServiceImpl(options);
}
