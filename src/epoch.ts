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
  | { action: "retry"; cause: Error }
  | { action: "raise"; error: Error }
  | { action: "stop" };

export interface Epoch {
  readonly id: number;
  readonly signal: AbortSignal;
  readonly live: boolean;
  readonly parent?: Epoch;
  child(): Epoch;
  complete(): void;
  abort(): void;
}

export type Decider = {
  decide(failure: Failure): Decision;
};

let nextId = 1;

class EpochImpl implements Epoch {
  readonly id: number;
  readonly signal: AbortSignal;
  readonly parent?: EpochImpl;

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

export function createDecider(): Decider {
  return {
    decide(failure) {
      switch (failure.kind) {
        case "expected":
          return { action: "stop" };

        case "fatal":
          return { action: "raise", error: failure.cause };

        case "retryable":
          return { action: "retry", cause: failure.cause };
      }
    },
  };
}
