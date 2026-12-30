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

import { cancelled, SwarmError, toSwarmError } from "./errors.ts";
import { reportError } from "./events.ts";
import { createOwner } from "./owner.ts";
import { Requires } from "./requires.ts";
import { createFollow } from "./view.ts";
import { handoverMethod, snapshotMethod } from "./store.ts";
import type { Epoch } from "./epoch.ts";
import type { Feed } from "./feed.ts";
import type { CallContext, Methods } from "./nodelocal.ts";
import type { Node } from "./node.ts";
import type { StateApi, StateOwner, StateSession } from "./owner.ts";
import type { FollowOptions, StatelessView, StatefulView } from "./view.ts";

export type ServiceStatus = "waiting" | "ready" | "stopped";

export type SetupOptions = {
  node: Node;
  signal: AbortSignal;
};

type ServiceMethods<M extends Methods> = {
  methods: M;
} & Partial<Disposable>;

type ServiceBase = {
  name: string;
  requires?: string[];
};

type ServiceOptions<M extends Methods> = ServiceBase & {
  stateful?: undefined;
  setup: (
    options: SetupOptions,
  ) => ServiceMethods<M> | Promise<ServiceMethods<M>>;
};

type StatefulRuntime<T, M extends Methods> = ServiceBase & {
  stateful: {
    resetState: boolean;
    merge?: (base: T, others: readonly T[]) => T;
    setup: (
      options: SetupOptions,
    ) => StatefulSpec<T, M> | Promise<StatefulSpec<T, M>>;
  };
};

type ServiceRuntime<T, M extends Methods> =
  | ServiceOptions<M>
  | StatefulRuntime<T, M>;

type Service = {
  readonly name: string;
  readonly node: Node;
  readonly status: ServiceStatus;
  stop(): void;
};

export type StatefulService<T> = Service & {
  readonly state: StateApi<T>;
};

export type StatelessService = Service;

export type StatelessDefinition<M extends Methods, I = void> = {
  readonly name: string;
  serve(node: Node, input: I): Promise<StatelessService>;
  follow(node: Node, options?: FollowOptions): StatelessView<M>;
};

export type StatefulDefinition<T, M extends Methods, I = void> = {
  readonly name: string;
  serve(node: Node, input: I): Promise<StatefulService<T>>;
  follow(node: Node, options?: FollowOptions): StatefulView<T, M>;
};

export type StatelessActionsContext = SetupOptions;

export type StatefulActionsContext<T> = {
  state: StateApi<T>;
} & StatelessActionsContext;

export type StatefulSpec<T, M extends Methods> = {
  state: (options: SetupOptions) => T | Promise<T>;
  actions?: (ctx: StatefulActionsContext<T>) => M | Promise<M>;
} & Partial<Disposable>;

export type StatelessSpec<M extends Methods> = {
  actions?: (ctx: StatelessActionsContext) => M | Promise<M>;
} & Partial<Disposable>;

export type StatefulOptions<T, M extends Methods, I = void> = {
  name: string;
  requires?: string[];
  resetState?: boolean;
  merge?: (base: T, others: readonly T[]) => T;
  stateless?: never;
  stateful: (
    options: SetupOptions,
    input: I,
  ) => StatefulSpec<T, M> | Promise<StatefulSpec<T, M>>;
};

export type StatelessOptions<M extends Methods, I = void> = {
  name: string;
  requires?: string[];
  resetState?: never;
  merge?: never;
  stateful?: never;
  stateless: (
    options: SetupOptions,
    input: I,
  ) => StatelessSpec<M> | Promise<StatelessSpec<M>>;
};

type PreparedMethods<M> = {
  methods: M;
  release(saveFinal: boolean): void;
};

function runDispose(node: Node, cleanup: (() => void) | undefined) {
  if (cleanup === undefined) {
    return;
  }

  try {
    cleanup();
  } catch (error) {
    reportError(node.events, error);
  }
}

class ServiceImpl<T, M extends Methods> implements Service {
  readonly name: string;
  readonly node: Node;

  private readonly requires: Requires;
  private readonly stateful: boolean;
  private readonly runtime: ServiceRuntime<T, M>;
  private readonly owner: StateOwner<T> | undefined;
  private readonly unsubscribes: Array<() => void> = [];
  private prepared: PreparedMethods<M> | undefined;
  private evaluating = false;
  private requested = false;
  private attempting: Epoch | undefined;
  private readonly lifetime: Epoch;

  constructor(node: Node, runtime: ServiceRuntime<T, M>) {
    this.name = runtime.name;
    this.node = node;
    this.requires = new Requires(node, runtime.requires ?? []);
    this.runtime = runtime;
    this.stateful = runtime.stateful !== undefined;

    if (runtime.stateful !== undefined) {
      this.owner = createOwner<T>(node, runtime.name, {
        resetState: runtime.stateful.resetState,
        merge: runtime.stateful.merge,
      });
    }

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

  get state(): StateApi<T> {
    if (this.owner === undefined) {
      throw new SwarmError(
        "rejected",
        "NOT_OWNER",
        `service ${this.name} has no state`,
        false,
      );
    }

    const state = this.owner.state();

    if (state === undefined) {
      throw new SwarmError(
        "rejected",
        "NOT_OWNER",
        `service ${this.name} is not the state owner`,
        false,
      );
    }

    return state;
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
        .registrations(this.name)
        .some((instance) => instance.nodeId === node.nodeId)
    ) {
      throw new SwarmError(
        "rejected",
        "SERVICE_DUPLICATE",
        `service ${this.name} is already registered`,
        false,
      );
    }

    try {
      this.evaluating = true;

      this.unsubscribes.push(
        ...this.requires.watch(() => {
          if (!this.requires.usable()) {
            this.attempting?.abort();
          }

          this.recheck();
        }),
      );

      this.unsubscribes.push(node.events.on("close", () => this.stop()));

      if (this.owner !== undefined) {
        this.unsubscribes.push(this.owner.start(() => this.recheck()));
      }

      this.requested = false;

      if (this.owner !== undefined) {
        await this.owner.prime();

        if (!this.lifetime.live) {
          return this;
        }
      }

      const failure = await this.runEvaluate();

      if (failure !== undefined) {
        throw failure;
      }

      return this;
    } catch (error) {
      this.stop();
      throw toSwarmError(error, "SETUP_FAILED");
    } finally {
      this.evaluating = false;

      if (this.requested && this.lifetime.live) {
        this.recheck();
      }
    }
  }

  stop() {
    if (this.lifetime.ended) {
      return;
    }

    this.lifetime.abort();
    this.requested = false;

    if (!this.node.isClosed) {
      this.node.unregister(this.name);
    }

    for (const unsubscribe of this.unsubscribes) {
      unsubscribe();
    }

    this.unsubscribes.length = 0;

    this.release(false);
  }

  private release(saveFinal: boolean) {
    const prepared = this.prepared;

    this.prepared = undefined;
    prepared?.release(saveFinal);
  }

  private instance() {
    return this.node
      .registrations(this.name)
      .find((instance) => instance.nodeId === this.node.nodeId);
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
        const prepared = await this.prepare(attempt.signal);

        if (!attempt.live) {
          prepared.release(false);
        } else {
          this.prepared = {
            methods: this.attachSnapshot(prepared.methods, snapshotMethod),
            release: prepared.release,
          };

          if (this.available() && this.elected()) {
            this.node.register(
              this.name,
              this.prepared.methods,
              this.meta("owner"),
            );
          } else if (!this.available()) {
            this.resign();
          } else {
            this.withdraw();
          }
        }
      } catch (err) {
        if (attempt.live && this.available() && this.elected()) {
          failure = this.fail(err);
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

  private async prepare(signal: AbortSignal): Promise<PreparedMethods<M>> {
    const node = this.node;

    if (this.runtime.stateful !== undefined) {
      const spec = await this.runtime.stateful.setup({ node, signal });
      let session: StateSession<T> | undefined;
      let done = false;

      const release = (saveFinal: boolean) => {
        if (done) {
          return;
        }

        done = true;
        session?.close(saveFinal);
        session = undefined;
        runDispose(node, spec[Symbol.dispose]);
      };

      try {
        if (signal.aborted) {
          throw cancelled();
        }

        session = await this.owner!.open(() => {
          if (signal.aborted) {
            throw cancelled();
          }

          return spec.state({ node, signal });
        });

        if (signal.aborted) {
          throw cancelled();
        }

        const actions =
          spec.actions === undefined
            ? {}
            : await spec.actions({ node, state: session.state, signal });

        return { methods: Object.assign({}, actions) as M, release };
      } catch (error) {
        release(false);
        throw error;
      }
    }

    const attempt = await this.runtime.setup({ node, signal });
    let done = false;

    return {
      methods: attempt.methods,
      release: () => {
        if (done) {
          return;
        }

        done = true;
        runDispose(node, attempt[Symbol.dispose]);
      },
    };
  }

  private withdraw() {
    const held = this.served();

    if (!held && this.prepared === undefined) {
      return;
    }

    this.release(true);

    if (held) {
      this.node.register(
        this.name,
        this.candidateMethods(),
        this.meta("candidate"),
      );
    }
  }

  private resign() {
    if (!this.node.isClosed) {
      this.node.unregister(this.name);
    }

    this.release(false);
  }

  private available() {
    return this.requires.usable();
  }

  private elected() {
    return this.owner === undefined || this.owner.elect();
  }

  private meta(phase: "candidate" | "owner") {
    return {
      stateful: this.stateful,
      startup: this.node.startup,
      phase,
    } as const;
  }

  private recheck() {
    if (!this.lifetime.live) {
      return;
    }

    if (this.evaluating) {
      this.requested = true;
      return;
    }

    void this.evaluate().catch((error) => reportError(this.node.events, error));
  }

  private async evaluate(): Promise<SwarmError | undefined> {
    if (!this.lifetime.live || this.evaluating) {
      return undefined;
    }

    this.evaluating = true;

    try {
      let failure: SwarmError | undefined;

      do {
        this.requested = false;
        failure = await this.runEvaluate();

        if (failure !== undefined) {
          reportError(this.node.events, failure);
        }
      } while (failure === undefined && this.requested && this.lifetime.live);

      return failure;
    } finally {
      this.evaluating = false;
    }
  }

  private async runEvaluate(): Promise<SwarmError | undefined> {
    if (!this.lifetime.live) {
      return undefined;
    }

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

    return this.serve();
  }

  private attachSnapshot(methods: M, method: string): M {
    const owner = this.owner;

    if (owner !== undefined) {
      Object.assign(methods, {
        [method]: (_ctx: CallContext, since?: unknown) =>
          owner.snapshot(typeof since === "number" ? since : null),
      });
    }

    return methods;
  }

  private candidateMethods(): M {
    return this.attachSnapshot({} as M, handoverMethod);
  }

  private announce() {
    this.node.register(
      this.name,
      this.candidateMethods(),
      this.meta("candidate"),
    );
  }

  private fail(error: unknown) {
    const failure = toSwarmError(error, "SETUP_FAILED");

    this.stop();

    return failure;
  }
}

function createService<M extends Methods>(
  node: Node,
  options: ServiceOptions<M>,
): Promise<Service> {
  const service = new ServiceImpl<unknown, M>(node, options);
  return service.start().then(() => service);
}

function createStatefulService<T, M extends Methods>(
  node: Node,
  options: StatefulRuntime<T, M>,
): Promise<StatefulService<T>> {
  const service = new ServiceImpl<T, M>(node, options);
  return service.start().then(() => service);
}

export function defineService<T, M extends Methods, I = void>(
  options: StatefulOptions<T, M, I>,
): StatefulDefinition<T, M, I>;
export function defineService<M extends Methods, I = void>(
  options: StatelessOptions<M, I>,
): StatelessDefinition<M, I>;
export function defineService<T, M extends Methods, I = void>(
  options: StatefulOptions<T, M, I> | StatelessOptions<M, I>,
): StatefulDefinition<T, M, I> | StatelessDefinition<M, I> {
  const name = options.name;
  const requires = options.requires;
  const feeds = new WeakMap<Node, Feed<T>>();
  const stateful = options.stateful !== undefined;
  const stateless = options.stateless !== undefined;

  if (stateful === stateless) {
    throw new SwarmError(
      "rejected",
      "SETUP_FAILED",
      `service ${name} must declare exactly one of stateful or stateless`,
      false,
    );
  }

  return {
    name,

    async serve(node: Node, input: I) {
      if (stateful && node.passive === "leaf") {
        throw new SwarmError(
          "rejected",
          "STATEFUL_ON_LEAF",
          `stateful service ${name} cannot attach to a leaf node`,
          false,
        );
      }

      if (!stateful) {
        const build = (options as StatelessOptions<M, I>).stateless;

        return createService<M>(node, {
          name,
          requires,
          setup: async ({ node, signal }) => {
            const spec = await build({ node, signal }, input);

            try {
              if (signal.aborted) {
                throw cancelled();
              }

              const actions =
                spec.actions === undefined
                  ? {}
                  : await spec.actions({ node, signal });

              return {
                methods: Object.assign({}, actions) as M,
                [Symbol.dispose]: spec[Symbol.dispose],
              };
            } catch (error) {
              runDispose(node, spec[Symbol.dispose]);
              throw error;
            }
          },
        });
      }

      const statefulOptions = options as StatefulOptions<T, M, I>;

      return createStatefulService<T, M>(node, {
        name,
        requires,
        stateful: {
          resetState: statefulOptions.resetState === true,
          merge: statefulOptions.merge,
          setup: (setupOptions) =>
            statefulOptions.stateful(setupOptions, input),
        },
      });
    },

    follow(node: Node, followOptions?: FollowOptions) {
      return createFollow<T, M>(node, followOptions, name, stateful, feeds);
    },
  } as StatefulDefinition<T, M, I> | StatelessDefinition<M, I>;
}
