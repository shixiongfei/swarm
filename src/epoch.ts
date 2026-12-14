/*
 * epoch.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

export type FailureKind = "retryable" | "fatal" | "expected";

export type Failure = {
  kind: FailureKind;
  cause: Error;
};

export type Decision =
  | { action: "retry"; delay: number }
  | { action: "raise"; error: Error }
  | { action: "cascade"; to: Epoch; cause: Error }
  | { action: "stop" };

export interface Epoch {
  readonly id: number;
  readonly signal: AbortSignal;
  readonly live: boolean;
  readonly parent?: Epoch;
  failedAt?: number;
  ancestors(): Epoch[];
  child(): Epoch;
  complete(): void;
  abort(): void;
}

export type Decider = {
  decide(epoch: Epoch, failure: Failure): Decision;
};

let nextId = 1;

class EpochImpl implements Epoch {
  readonly id: number;
  readonly signal: AbortSignal;
  readonly parent?: Epoch;
  failedAt?: number;

  private readonly controller = new AbortController();
  private readonly children = new Set<EpochImpl>();
  private done = false;

  constructor(parent?: EpochImpl) {
    this.id = nextId++;
    this.parent = parent;
    this.signal = this.controller.signal;
    parent?.children.add(this);
  }

  get live(): boolean {
    return !this.done && (this.parent?.live ?? true);
  }

  child(): Epoch {
    return new EpochImpl(this);
  }

  ancestors(): Epoch[] {
    const chain: Epoch[] = [];
    let cursor: Epoch | undefined = this;
    while (cursor !== undefined) {
      chain.push(cursor);
      cursor = cursor.parent;
    }
    return chain;
  }

  complete(): void {
    this.finish(false);
  }

  abort(): void {
    this.finish(true);
  }

  private finish(abort: boolean): void {
    if (this.done) {
      return;
    }

    this.done = true;

    if (abort) {
      this.controller.abort();

      for (const child of this.children) {
        child.abort();
      }
    }

    this.children.clear();

    if (this.parent instanceof EpochImpl) {
      this.parent.children.delete(this);
    }
  }
}

export function createEpoch(parent?: Epoch): Epoch {
  return new EpochImpl(parent as EpochImpl | undefined);
}

export function classifyFailure(
  error: unknown,
  options: {
    cancelled?: (error: unknown) => boolean;
    closed?: (error: unknown) => boolean;
    retriable?: (error: unknown) => boolean;
  } = {},
): Failure {
  const cause = error instanceof Error ? error : new Error(String(error));

  if (options.cancelled?.(error) || options.closed?.(error)) {
    return { kind: "expected", cause };
  }

  if (options.retriable?.(error)) {
    return { kind: "retryable", cause };
  }

  return { kind: "fatal", cause };
}

export type DeciderConfig = {
  maxRestarts: number;
  periodMs: number;
  baseDelayMs: number;
};

export function createDecider(config: DeciderConfig): Decider {
  return {
    decide(epoch, failure) {
      switch (failure.kind) {
        case "expected":
          return { action: "stop" };

        case "fatal":
          return { action: "raise", error: failure.cause };

        case "retryable": {
          const since = Date.now() - config.periodMs;
          const restarts = epoch
            .ancestors()
            .filter(
              (ancestor) =>
                ancestor.failedAt !== undefined && ancestor.failedAt >= since,
            ).length;

          if (restarts >= config.maxRestarts) {
            return {
              action: "cascade",
              to: epoch.parent ?? epoch,
              cause: failure.cause,
            };
          }

          return {
            action: "retry",
            delay: config.baseDelayMs * 2 ** restarts,
          };
        }
      }
    },
  };
}
