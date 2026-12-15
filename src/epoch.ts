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

export interface Epoch {
  readonly id: number;
  readonly signal: AbortSignal;
  readonly live: boolean;
  readonly parent?: Epoch;
  child(): Epoch;
  complete(): void;
  abort(): void;
}

let nextId = 1;

class EpochImpl implements Epoch {
  readonly id: number;
  readonly signal: AbortSignal;
  readonly parent?: EpochImpl;

  private readonly controller = new AbortController();
  private readonly children = new Set<EpochImpl>();
  private finished = false;

  constructor(parent?: EpochImpl, signal?: AbortSignal) {
    this.id = nextId++;
    this.parent = parent;
    this.signal = this.controller.signal;
    parent?.children.add(this);

    if (signal !== undefined) {
      if (signal.aborted) {
        this.finish(true);
      } else {
        signal.addEventListener("abort", () => this.finish(true), {
          once: true,
        });
      }
    }
  }

  get live(): boolean {
    return !this.finished && (this.parent?.live ?? true);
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
    if (this.finished) {
      return;
    }

    this.finished = true;

    if (abort) {
      this.controller.abort();

      for (const child of this.children) {
        child.finish(true);
      }
    }

    this.children.clear();

    if (this.parent instanceof EpochImpl) {
      this.parent.children.delete(this);
    }
  }
}

export function createEpoch(parent?: Epoch, signal?: AbortSignal): Epoch {
  return new EpochImpl(parent as EpochImpl | undefined, signal);
}
