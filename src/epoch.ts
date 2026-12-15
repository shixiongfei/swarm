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
  readonly ended: boolean;
  readonly parent?: Epoch;
  children(): readonly Epoch[];
  child(): Epoch;
  abort(): void;
}

let nextId = 1;

class EpochImpl implements Epoch {
  readonly id: number;
  readonly signal: AbortSignal;
  readonly parent?: EpochImpl;

  private readonly controller = new AbortController();
  private readonly childSet = new Set<EpochImpl>();
  private finished = false;
  private self = false;

  constructor(parent?: EpochImpl, signal?: AbortSignal) {
    this.id = nextId++;
    this.parent = parent;
    this.signal = this.controller.signal;
    if (parent !== undefined) {
      parent.childSet.add(this);
    }

    if (parent !== undefined && !parent.live) {
      this.finish(false);
    } else if (signal !== undefined) {
      if (signal.aborted) {
        this.finish(false);
      } else {
        signal.addEventListener("abort", () => this.finish(false), {
          once: true,
        });
      }
    }
  }

  get live(): boolean {
    return !this.finished && (this.parent?.live ?? true);
  }

  get ended(): boolean {
    return this.self;
  }

  children(): readonly Epoch[] {
    return [...this.childSet];
  }

  child(): Epoch {
    return new EpochImpl(this);
  }

  abort(): void {
    this.finish(true);
  }

  private finish(self: boolean): void {
    if (self) {
      this.self = true;
    }

    if (this.finished) {
      return;
    }

    this.finished = true;
    this.controller.abort();

    for (const child of this.childSet) {
      child.finish(false);
    }

    this.childSet.clear();

    if (this.parent instanceof EpochImpl) {
      this.parent.childSet.delete(this);
    }
  }
}

export function createEpoch(parent?: Epoch, signal?: AbortSignal): Epoch {
  return new EpochImpl(parent as EpochImpl | undefined, signal);
}
