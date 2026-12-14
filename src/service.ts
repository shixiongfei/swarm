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
import { classifyFailure, createDecider } from "./epoch.ts";
import { createOwnerService } from "./owner.ts";
import { Requires } from "./requires.ts";
import { createFollow } from "./view.ts";
import { snapshotMethod } from "./store.ts";
import type { Epoch, Failure } from "./epoch.ts";
import type { Feed } from "./feed.ts";
import type { CallContext, Methods } from "./local.ts";
import type { Node } from "./node.ts";
import type { StateApi } from "./owner.ts";
import type { FollowOptions, StatelessView, StatefulView } from "./view.ts";

export type ServiceStatus = "waiting" | "ready" | "stopped";

export type SetupOptions = {
  node: Node;
};

export type ServiceOptions<M extends Methods> = {
  name: string;
  requires?: string[];
  stateful?: boolean;
  prime?: (node: Node) => Promise<void>;
  setup: (options: SetupOptions) => M | Promise<M>;
  snapshot?: (since: number | null) => unknown;
  gate?: () => boolean;
  start?: (node: Node, recheck: () => void) => () => void;
  state?: () => StateApi<any>;
};

export type Service = {
  readonly name: string;
  readonly node: Node;
  readonly status: ServiceStatus;
  stop(): void;
};

export type StatefulService<T> = Service & {
  readonly state: StateApi<T>;
};

export type StatelessService = Service;

export type StatelessDefinition<M extends Methods> = {
  readonly name: string;
  serve(node: Node): Promise<StatelessService>;
  follow(node: Node, options?: FollowOptions): StatelessView<M>;
};

export type StatefulDefinition<T, M extends Methods, I = void> = {
  readonly name: string;
  serve(node: Node, input: I): Promise<StatefulService<T>>;
  follow(node: Node, options?: FollowOptions): StatefulView<T, M>;
};

export type StatefulOptions<T, M extends Methods, I = void> = {
  name: string;
  requires?: string[];
  resetState?: boolean;
  state: (input: I) => T | Promise<T>;
  actions?: (ctx: { node: Node; state: StateApi<T> }) => M | Promise<M>;
};

export type StatelessOptions<M extends Methods> = {
  name: string;
  requires?: string[];
  resetState?: undefined;
  state?: undefined;
  actions: (ctx: { node: Node }) => M | Promise<M>;
};

class ServiceImpl<M extends Methods> implements Service {
  readonly name: string;
  readonly node: Node;

  private readonly requires: Requires;
  private readonly stateful: boolean;
  private readonly options: ServiceOptions<M>;
  private readonly unsubscribes: Array<() => void> = [];
  private methods: M | undefined;
  private evaluating = false;
  private attempting: Epoch | undefined;
  private readonly lifetime: Epoch;
  private readonly decider = createDecider();
  private attaching = true;
  private waiting = false;
  private stopStart: (() => void) | undefined;

  constructor(node: Node, options: ServiceOptions<M>) {
    this.name = options.name;
    this.requires = new Requires(
      options.requires === undefined ? [] : options.requires,
    );
    this.stateful = options.stateful === true;
    this.options = options;
    this.node = node;
    this.lifetime = node.epoch.child();
  }

  get status(): ServiceStatus {
    if (!this.lifetime.live) {
      return "stopped";
    }

    const instance = this.instance();

    return instance !== undefined && instance.meta.phase === "owner"
      ? "ready"
      : "waiting";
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
            instance.service === this.name && instance.nodeId === node.nodeId,
        )
    ) {
      throw new SwarmError(
        "rejected",
        "SERVICE_DUPLICATE",
        `service ${this.name} is already registered`,
        false,
      );
    }

    this.unsubscribes.push(
      ...this.requires.watch(node, () => {
        if (!this.requires.usable()) {
          this.attempting?.abort();
        }

        if (!this.attaching) {
          void this.evaluate().catch((error) =>
            reportError(this.node.events, error),
          );
        }
      }),
    );

    this.unsubscribes.push(node.events.on("close", () => this.stop()));

    if (this.options.prime !== undefined) {
      await this.options.prime(node);

      if (!this.lifetime.live) {
        return this;
      }
    }

    this.stopStart = this.options.start?.(node, () => {
      if (!this.attaching) {
        void this.evaluate().catch((error) =>
          reportError(this.node.events, error),
        );
      }
    });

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

    return this;
  }

  stop() {
    if (!this.lifetime.live) {
      return;
    }

    this.lifetime.abort();

    const methods = this.methods;

    this.methods = undefined;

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

  private instance() {
    return this.node
      .registrations()
      .find(
        (instance) =>
          instance.service === this.name &&
          instance.nodeId === this.node.nodeId,
      );
  }

  private served() {
    return this.instance()?.meta.phase === "owner";
  }

  private async serve(): Promise<SwarmError | undefined> {
    if (!this.lifetime.live || this.served()) {
      return undefined;
    }

    for (;;) {
      if (!this.lifetime.live || this.served()) {
        return undefined;
      }

      if (!this.available()) {
        this.resign();
        return undefined;
      }

      if (!this.elected()) {
        this.withdraw();
        return undefined;
      }

      const attempt = this.lifetime.child();

      this.attempting = attempt;

      let failure;

      try {
        const reused = this.stateful ? undefined : this.methods;
        const methods =
          reused === undefined
            ? await this.options.setup({ node: this.node })
            : reused;

        if (!attempt.live) {
          if (reused === undefined) {
            this.dispose(methods);
          }
        } else {
          const snapshot = this.options.snapshot;

          if (snapshot !== undefined) {
            Object.assign(methods, {
              [snapshotMethod]: (_ctx: CallContext, since?: unknown) =>
                snapshot(typeof since === "number" ? since : null),
            });
          }

          this.methods = methods;

          if (this.available() && this.elected()) {
            this.node.register(this.name, methods, this.meta("owner"));
          } else if (!this.available()) {
            this.resign();
          } else {
            this.withdraw();
          }
        }
      } catch (err) {
        if (this.lifetime.live) {
          const classifiable: Failure = classifyFailure(err, {
            closed: () =>
              attempt.live && !(this.available() && this.elected()),
            retriable: () => !attempt.live,
          });
          const decision = this.decider.decide(classifiable);

          switch (decision.action) {
            case "retry":
              reportError(
                this.node.events,
                toSwarmError(decision.cause, "SETUP_FAILED"),
              );
              break;
            case "raise":
              failure = this.fail(decision.error);
              break;
            case "stop":
              break;
          }
        }
      } finally {
        if (this.attempting === attempt) {
          this.attempting = undefined;
        }
      }

      if (failure !== undefined || attempt.live) {
        return failure;
      }
    }
  }

  private withdraw() {
    const held = this.served();
    const stale = this.stateful && this.methods !== undefined;

    if (!held && !stale) {
      return;
    }

    const methods = this.stateful ? this.methods : undefined;

    if (this.stateful) {
      this.methods = undefined;
    }

    if (held) {
      this.node.register(this.name, {}, this.meta("candidate"));
    }

    if (methods !== undefined) {
      this.dispose(methods);
    }
  }

  private resign() {
    const stale =
      this.served() || (this.stateful && this.methods !== undefined);

    if (stale) {
      const methods = this.stateful ? this.methods : undefined;

      if (this.stateful) {
        this.methods = undefined;
      }

      if (methods !== undefined) {
        this.dispose(methods);
      }
    }

    if (!this.node.isClosed) {
      this.node.unregister(this.name);
    }
  }

  private available() {
    return this.requires.usable();
  }

  private elected() {
    return this.options.gate === undefined || this.options.gate();
  }

  private meta(phase: "candidate" | "owner") {
    return {
      stateful: this.stateful,
      startup: this.node.startup,
      phase,
    } as const;
  }

  private async evaluate(): Promise<SwarmError | undefined> {
    if (!this.lifetime.live || this.evaluating) {
      return undefined;
    }

    this.evaluating = true;

    try {
      if (!this.available()) {
        this.resign();
        return undefined;
      }

      if (this.instance() === undefined) {
        this.announce();
      }

      if (!this.elected()) {
        this.withdraw();
        return undefined;
      }

      const failure = await this.serve();

      if (failure !== undefined && !this.waiting) {
        reportError(this.node.events, failure);
      }

      return failure;
    } finally {
      this.evaluating = false;
    }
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
): Promise<StatefulService<T>>;
export function createService<M extends Methods>(
  node: Node,
  options: ServiceOptions<M>,
): Promise<Service>;
export function createService<M extends Methods>(
  node: Node,
  options: ServiceOptions<M>,
): Promise<Service> {
  const service = new ServiceImpl(node, options);

  return service.start().then(
    () => service,
    (error) => {
      throw error;
    },
  );
}

export function defineService<T, M extends Methods, I = void>(
  options: StatefulOptions<T, M, I>,
): StatefulDefinition<T, M, I>;
export function defineService<M extends Methods>(
  options: StatelessOptions<M>,
): StatelessDefinition<M>;
export function defineService<T, M extends Methods, I = void>(
  options: StatefulOptions<T, M, I> | StatelessOptions<M>,
): StatefulDefinition<T, M, I> | StatelessDefinition<M> {
  const name = options.name;
  const initial = options.state;
  const requires = options.requires;
  const resetState = options.resetState;
  const feeds = new WeakMap<Node, Feed<T>>();

  const build = options.actions as
    | ((ctx: { node: Node; state?: StateApi<T> }) => M | Promise<M>)
    | undefined;

  const buildMethods = async (node: Node, state?: StateApi<T>) => {
    const methods: Record<
      string,
      (ctx: CallContext, ...args: unknown[]) => unknown
    > = {};

    if (build !== undefined) {
      Object.assign(
        methods,
        await build(state === undefined ? { node } : { node, state }),
      );
    }

    return methods;
  };

  return {
    name,

    async serve(node: Node, input: I) {
      if (initial !== undefined && node.passive === "leaf") {
        throw new SwarmError(
          "rejected",
          "STATEFUL_ON_LEAF",
          `stateful service ${name} cannot attach to a leaf node`,
          false,
        );
      }

      if (initial === undefined) {
        return createService<M>(node, {
          name,
          requires,
          setup: async ({ node }) => (await buildMethods(node)) as M,
        });
      }

      return createService<T, M>(
        node,
        createOwnerService<T, M>(
          name,
          () => initial(input),
          buildMethods,
          requires,
          resetState,
        ),
      );
    },

    follow(node: Node, followOptions?: FollowOptions) {
      return createFollow<T, M>(
        node,
        followOptions,
        name,
        initial !== undefined,
        feeds,
      );
    },
  } as StatefulDefinition<T, M, I> | StatelessDefinition<M>;
}
