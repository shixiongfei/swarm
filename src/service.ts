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

import { SwarmError, toSwarmError } from "./errors.ts";
import { reportError } from "./events.ts";
import type { Methods } from "./local.ts";
import type { Node } from "./node.ts";
import type { StateApi } from "./owner.ts";
import type { WatchEvent } from "./registry.ts";

export type ServiceStatus = "waiting" | "ready";

export type SetupOptions = {
  node: Node;
};

export type ServiceOptions<M extends Methods> = {
  name: string;
  requires?: string[];
  stateful?: boolean;
  setup: (options: SetupOptions) => M | Promise<M>;
  gate?: () => boolean;
  start?: (node: Node, recheck: () => void) => () => void;
  state?: () => StateApi<any>;
};

export type Service<M extends Methods = Methods> = {
  readonly name: string;
  readonly node: Node;
  readonly status: ServiceStatus;
  stop(): void;
};

export type StatefulService<T, M extends Methods = Methods> = Service<M> & {
  readonly state: StateApi<T>;
};

class ServiceImpl<M extends Methods> implements Service<M> {
  readonly name: string;
  readonly node: Node;

  private readonly requires: string[];
  private readonly stateful: boolean;
  private readonly options: ServiceOptions<M>;
  private readonly providers = new Map<string, Set<string>>();
  private readonly unsubscribes: Array<() => void> = [];
  private methods: M | undefined;
  private current: ServiceStatus = "waiting";
  private preparing = false;
  private attaching = true;
  private closed = false;
  private generation = 0;
  private waiting = false;
  private stopStart: (() => void) | undefined;

  constructor(node: Node, options: ServiceOptions<M>) {
    this.name = options.name;
    this.requires = options.requires === undefined ? [] : options.requires;
    this.stateful = options.stateful === true;
    this.options = options;
    this.node = node;

    for (const dependency of this.requires) {
      this.providers.set(dependency, new Set<string>());
    }
  }

  get status() {
    return this.current;
  }

  get state() {
    if (this.options.state === undefined) {
      throw new SwarmError(
        "rejected",
        "NOT_OWNER",
        `service ${this.name} has no state`,
        false,
      );
    }

    return this.options.state();
  }

  async start() {
    const node = this.node;

    if (!node.isOpen) {
      throw new SwarmError(
        "rejected",
        "CLOSED",
        node.isClosed ? "node is closed" : "node is draining",
        false,
      );
    }

    if (
      node
        .registrations()
        .some(
          (instance) =>
            instance.service === this.name &&
            instance.nodeId === node.nodeId,
        )
    ) {
      throw new SwarmError(
        "rejected",
        "SERVICE_DUPLICATE",
        `service ${this.name} is already registered`,
        false,
      );
    }

    this.generation += 1;
    this.current = "waiting";

    for (const dependency of this.requires) {
      this.unsubscribes.push(
        node.watch(dependency, (event) => this.observe(dependency, event)),
      );
    }

    this.unsubscribes.push(node.events.on("close", () => this.stop()));

    this.announce();
    this.stopStart = this.options.start?.(node, () => {
      if (!this.attaching) {
        void this.evaluate();
      }
    });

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
      this.stop();
      throw failure;
    }

    if (this.generation === generation && !this.served() && !this.stateful) {
      void this.evaluate();
    }

    return this;
  }

  stop() {
    if (this.closed) {
      return;
    }

    this.closed = true;
    this.generation += 1;

    const methods = this.methods;

    this.methods = undefined;
    this.current = "waiting";

    if (!this.node.isClosed) {
      this.node.unregister(this.name);
    }

    this.stopStart?.();
    this.stopStart = undefined;

    for (const unsubscribe of this.unsubscribes) {
      unsubscribe();
    }

    this.unsubscribes.length = 0;

    if (methods !== undefined) {
      this.dispose(methods);
    }
  }

  private served() {
    return this.node
      .registrations()
      .some(
        (instance) =>
          instance.service === this.name &&
          instance.nodeId === this.node.nodeId &&
          instance.meta.phase === "owner",
      );
  }

  private async serve() {
    if (this.closed || this.preparing || this.served()) {
      return undefined;
    }

    this.preparing = true;

    const generation = this.generation;
    let failure;

    try {
      let methods = this.methods;

      if (methods === undefined) {
        methods = await this.options.setup({ node: this.node });

        if (this.generation === generation) {
          this.methods = methods;
        } else {
          this.dispose(methods);
        }
      }

      if (this.generation === generation && this.present()) {
        this.node.register(this.name, methods, this.meta("owner"));
        this.current = "ready";
      } else if (!this.closed) {
        this.current = "waiting";
      }
    } catch (err) {
      if (this.generation === generation) {
        failure = this.fail(err);
      }
    } finally {
      this.preparing = false;
    }

    if (!this.served() && !this.closed && !this.stateful) {
      void this.evaluate();
    }

    return failure;
  }

  private withdraw() {
    if (!this.served()) {
      return;
    }

    this.generation += 1;

    if (!this.closed) {
      this.current = "waiting";
    }

    const methods = this.methods;

    if (this.stateful) {
      this.methods = undefined;
    }

    this.node.register(this.name, {}, this.meta("candidate"));

    if (this.stateful && methods !== undefined) {
      this.dispose(methods);
    }
  }

  private present() {
    for (const providers of this.providers.values()) {
      if (providers.size === 0) {
        return false;
      }
    }

    return this.options.gate === undefined ? true : this.options.gate();
  }

  private meta(phase: "candidate" | "owner") {
    return {
      stateful: this.stateful,
      startup: this.node.startup,
      phase,
    } as const;
  }

  private observe(dependency: string, event: WatchEvent) {
    const providers = this.providers.get(dependency);

    if (providers === undefined) {
      return;
    }

    if (event.type === "up" && event.instance.meta.phase === "owner") {
      providers.add(event.instance.nodeId);
    } else {
      providers.delete(event.instance.nodeId);
    }

    if (this.attaching) {
      return;
    }

    void this.evaluate();
  }

  private evaluate() {
    if (this.closed) {
      return undefined;
    }

    if (!this.present()) {
      this.withdraw();
      return undefined;
    }

    return this.serve().then((failure) => {
      if (failure !== undefined && !this.waiting) {
        reportError(this.node.events, failure);
      }

      return failure;
    });
  }

  private announce() {
    this.node.register(this.name, {}, this.meta("candidate"));
  }

  private dispose(methods: M) {
    try {
      methods[Symbol.dispose]?.();
    } catch (error) {
      reportError(this.node.events, error);
    }
  }

  private fail(error: unknown) {
    const failure = toSwarmError(error, "SETUP_FAILED");

    this.stop();

    return failure;
  }
}

export function createService<T, M extends Methods>(
  node: Node,
  options: ServiceOptions<M> & { state: () => StateApi<T> },
): Promise<StatefulService<T, M>>;
export function createService<M extends Methods>(
  node: Node,
  options: ServiceOptions<M>,
): Promise<Service<M>>;
export function createService<M extends Methods>(
  node: Node,
  options: ServiceOptions<M>,
): Promise<Service<M>> {
  const service = new ServiceImpl(node, options);

  return service.start().then(
    () => service,
    (error) => {
      throw error;
    },
  );
}
