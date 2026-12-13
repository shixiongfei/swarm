/*
 * requires.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import type { Node } from "./node.ts";
import type { WatchEvent } from "./registry.ts";

type Provider = {
  live: Set<string>;
  established: boolean;
  stateful: boolean;
};

function forget(provider: Provider) {
  provider.established = false;
  provider.stateful = false;
}

function available(provider: Provider) {
  if (provider.live.size === 0) {
    return false;
  }

  return !provider.stateful || provider.established;
}

export class Requires {
  private readonly providers = new Map<string, Provider>();

  constructor(dependencies: string[]) {
    for (const dependency of dependencies) {
      this.providers.set(dependency, {
        live: new Set<string>(),
        established: false,
        stateful: false,
      });
    }
  }

  watch(node: Node, onChange: () => void) {
    const unsubscribes: Array<() => void> = [];

    for (const dependency of this.providers.keys()) {
      unsubscribes.push(
        node.watch(dependency, (event) =>
          this.observe(dependency, event, onChange),
        ),
      );
    }

    return unsubscribes;
  }

  usable() {
    for (const provider of this.providers.values()) {
      if (!available(provider)) {
        return false;
      }
    }

    return true;
  }

  private observe(
    dependency: string,
    event: WatchEvent,
    onChange: () => void,
  ) {
    const provider = this.providers.get(dependency);

    if (provider === undefined) {
      return;
    }

    const { nodeId, meta } = event.instance;

    if (event.type === "down") {
      provider.live.delete(nodeId);
    } else {
      provider.live.add(nodeId);
      provider.stateful = meta.stateful;

      if (meta.phase === "owner") {
        provider.established = true;
      }
    }

    if (provider.live.size === 0) {
      forget(provider);
    }

    onChange();
  }
}
