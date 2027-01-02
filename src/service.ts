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
import { once } from "./once.ts";
import { createOwner } from "./owner.ts";
import { Requires } from "./requires.ts";
import { createFollow } from "./view.ts";
import { handoverMethod, snapshotMethod } from "./store.ts";
import type { Epoch } from "./epoch.ts";
import type { Feed } from "./feed.ts";
import type { Node } from "./node.ts";
import type { CallContext, Methods } from "./nodelocal.ts";
import type { StateApi, StateOwner, StateSession } from "./owner.ts";
import type { FollowOptions, StatelessView, StatefulView } from "./view.ts";

export type ServiceStatus = "waiting" | "ready" | "stopped";

export type SetupOptions = {
  node: Node;
  signal: AbortSignal;
};

type ServiceBase = {
  name: string;
  requires?: string[];
};

type StatelessRuntime<M extends Methods<M>> = ServiceBase & {
  stateful?: undefined;
  setup: (
    options: SetupOptions,
  ) => StatelessSpec<M> | Promise<StatelessSpec<M>>;
};

type StatefulRuntime<T, M extends Methods<M>> = ServiceBase & {
  stateful: {
    setup: (
      options: SetupOptions,
    ) => StatefulSpec<T, M> | Promise<StatefulSpec<T, M>>;
  };
};

type ServiceRuntime<T, M extends Methods<M>> =
  | StatelessRuntime<M>
  | StatefulRuntime<T, M>;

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

type Fits<S, T> = true extends (
  T extends unknown
    ? S extends T
      ? S extends readonly unknown[]
        ? true
        : string extends keyof T
          ? true
          : Exclude<keyof S, keyof T> extends never
            ? true
            : false
      : false
    : never
)
  ? true
  : false;

type SpecCheck<R, T, M> = (R extends { state: () => infer S }
  ? Fits<Awaited<S>, T> extends true
    ? unknown
    : { state: () => never }
  : unknown) &
  (R extends { upgrade?: (...args: any[]) => infer U }
    ? Fits<Awaited<U>, T> extends true
      ? unknown
      : { upgrade?: () => never }
    : unknown) &
  (R extends { actions: (...args: any[]) => infer A }
    ? Fits<Awaited<A>, M> extends true
      ? unknown
      : { actions: () => never }
    : unknown);

export type StatefulRef<T, M extends Methods<M>> = {
  readonly name: string;
  follow(node: Node, options?: FollowOptions): StatefulView<T, M>;
  implement<R extends StatefulSpec<T, M>, I = void>(
    setup: (
      options: SetupOptions,
      input: I,
    ) => (R & SpecCheck<R, T, M>) | Promise<R & SpecCheck<R, T, M>>,
  ): StatefulImplementation<T, I>;
};

export type StatelessRef<M extends Methods<M>> = {
  readonly name: string;
  follow(node: Node, options?: FollowOptions): StatelessView<M>;
  implement<R extends StatelessSpec<M>, I = void>(
    setup: (
      options: SetupOptions,
      input: I,
    ) => (R & SpecCheck<R, never, M>) | Promise<R & SpecCheck<R, never, M>>,
  ): StatelessImplementation<I>;
};

export type StatefulImplementation<T, I = void> = {
  serve(node: Node, input: I): Promise<StatefulService<T>>;
};

export type StatelessImplementation<I = void> = {
  serve(node: Node, input: I): Promise<StatelessService>;
};

export type StatefulSpec<T, M extends Methods<M>> = {
  state: () => T | Promise<T>;
  upgrade?: (previous: T, others: readonly T[]) => T | Promise<T>;
  actions: (state: StateApi<T>) => M | Promise<M>;
} & Partial<Disposable>;

export type StatelessSpec<M extends Methods<M>> = {
  actions: () => M | Promise<M>;
} & Partial<Disposable>;

export type StatelessOptions = ServiceBase & { stateful: false };
export type StatefulOptions = ServiceBase & { stateful: true };

type PreparedMethods<M> = {
  methods: M;
  release(saveFinal: boolean): void;
};

type ServicePart<T, M extends Methods<M>> =
  | {
      readonly owner: StateOwner<T>;
      readonly setup: (
        options: SetupOptions,
      ) => StatefulSpec<T, M> | Promise<StatefulSpec<T, M>>;
    }
  | {
      readonly owner: undefined;
      readonly setup: (
        options: SetupOptions,
      ) => StatelessSpec<M> | Promise<StatelessSpec<M>>;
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

class ServiceImpl<T, M extends Methods<M>> implements Service {
  readonly name: string;
  readonly node: Node;

  private readonly requires: Requires;
  private readonly part: ServicePart<T, M>;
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
    this.part =
      runtime.stateful === undefined
        ? { owner: undefined, setup: runtime.setup }
        : {
            owner: createOwner<T>(node, runtime.name),
            setup: runtime.stateful.setup,
          };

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
    if (this.part.owner === undefined) {
      throw new SwarmError(
        "rejected",
        "NOT_OWNER",
        `service ${this.name} has no state`,
        false,
      );
    }

    const state = this.part.owner.state();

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
      const owner = this.part.owner;
      const failure = await this.evaluate(async () => {
        this.unsubscribes.push(
          ...this.requires.watch(() => {
            if (!this.requires.usable()) {
              this.attempting?.abort();
            }

            this.recheck();
          }),
        );

        this.unsubscribes.push(node.events.on("close", () => this.stop()));

        if (owner !== undefined) {
          this.unsubscribes.push(owner.start(() => this.recheck()));
          await owner.prime();
        }
      });

      if (failure !== undefined) {
        throw failure;
      }

      return this;
    } catch (error) {
      this.stop();
      throw toSwarmError(error, "SETUP_FAILED");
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
    const part = this.part;
    let session: StateSession<T> | undefined;
    let cleanup: (() => void) | undefined;

    const release = once((saveFinal: boolean) => {
      session?.close(saveFinal);
      session = undefined;
      runDispose(node, cleanup);
    });

    try {
      if (part.owner === undefined) {
        const spec = await part.setup({ node, signal });

        cleanup = spec[Symbol.dispose]?.bind(spec);

        if (signal.aborted) {
          throw cancelled();
        }

        const actions = await spec.actions();

        return { methods: Object.assign({}, actions) as M, release };
      }

      const spec = await part.setup({ node, signal });

      cleanup = spec[Symbol.dispose]?.bind(spec);

      if (signal.aborted) {
        throw cancelled();
      }

      const { state, upgrade } = spec;

      session = await part.owner.open({
        state: () => {
          if (signal.aborted) {
            throw cancelled();
          }

          return state();
        },
        upgrade:
          upgrade === undefined
            ? undefined
            : (previous, others) => {
                if (signal.aborted) {
                  throw cancelled();
                }

                return upgrade(previous, others);
              },
      });

      if (signal.aborted) {
        throw cancelled();
      }

      const actions = await spec.actions(session.state);

      return { methods: Object.assign({}, actions) as M, release };
    } catch (error) {
      release(false);
      throw error;
    }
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
    const owner = this.part.owner;

    return owner === undefined || owner.elect();
  }

  private meta(phase: "candidate" | "owner") {
    return {
      stateful: this.part.owner !== undefined,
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

    void this.evaluate().then(
      (failure) => {
        if (failure !== undefined) {
          reportError(this.node.events, failure);
        }
      },
      (error) => reportError(this.node.events, error),
    );
  }

  private async evaluate(
    initial?: () => Promise<void>,
  ): Promise<SwarmError | undefined> {
    if (!this.lifetime.live || this.evaluating) {
      return undefined;
    }

    this.evaluating = true;

    try {
      if (initial !== undefined) {
        await initial();
      }

      let failure: SwarmError | undefined;

      do {
        this.requested = false;
        failure = await this.runEvaluate();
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
    const owner = this.part.owner;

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

async function createStatelessService<M extends Methods<M>>(
  node: Node,
  options: StatelessRuntime<M>,
): Promise<StatelessService> {
  const service = new ServiceImpl<unknown, M>(node, options);
  await service.start();
  return service;
}

async function createStatefulService<T, M extends Methods<M>>(
  node: Node,
  options: StatefulRuntime<T, M>,
): Promise<StatefulService<T>> {
  if (node.passive === "leaf") {
    throw new SwarmError(
      "rejected",
      "STATEFUL_ON_LEAF",
      `stateful service ${options.name} cannot attach to a leaf node`,
      false,
    );
  }

  const service = new ServiceImpl<T, M>(node, options);
  await service.start();
  return service;
}

function defineStatefulService<T, M extends Methods<M>>(
  name: string,
  requires?: string[],
): StatefulRef<T, M> {
  const feeds = new WeakMap<Node, Feed<T>>();

  return {
    name,

    follow(node, followOptions) {
      return createFollow<T, M>(node, followOptions, name, true, feeds);
    },

    implement(setup) {
      return {
        async serve(node, input) {
          return await createStatefulService<T, M>(node, {
            name,
            requires,
            stateful: { setup: (setupOptions) => setup(setupOptions, input) },
          });
        },
      };
    },
  };
}

function defineStatelessService<M extends Methods<M>>(
  name: string,
  requires?: string[],
): StatelessRef<M> {
  return {
    name,

    follow(node, followOptions) {
      return createFollow<M>(node, followOptions, name, false);
    },

    implement(setup) {
      return {
        async serve(node, input) {
          return await createStatelessService<M>(node, {
            name,
            requires,
            setup: (setupOptions) => setup(setupOptions, input),
          });
        },
      };
    },
  };
}

export function defineService<T, M extends Methods<M>>(
  options: StatefulOptions,
): StatefulRef<T, M>;
export function defineService<M extends Methods<M>>(
  options: StatelessOptions,
): StatelessRef<M>;
export function defineService<T, M extends Methods<M>>(
  options: StatefulOptions | StatelessOptions,
): StatefulRef<T, M> | StatelessRef<M> {
  const { name, requires, stateful } = options;

  if (typeof stateful !== "boolean") {
    throw new SwarmError(
      "rejected",
      "SETUP_FAILED",
      `service ${name} must declare stateful as a boolean`,
      false,
    );
  }

  return stateful
    ? defineStatefulService<T, M>(name, requires)
    : defineStatelessService<M>(name, requires);
}
