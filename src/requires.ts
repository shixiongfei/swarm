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
import type { Instance, WatchEvent } from "./registry.ts";

function stateful(instances: Instance[]) {
  return instances.some((instance) => instance.meta.stateful);
}

export class Requires {
  private readonly node: Node;
  private readonly dependencies: string[];
  private readonly established = new Set<string>();

  constructor(node: Node, dependencies: string[]) {
    this.node = node;
    this.dependencies = dependencies;
  }

  watch(onChange: () => void) {
    return this.dependencies.map((dependency) =>
      this.node.watch(dependency, (event) => {
        this.observe(dependency, event);
        onChange();
      }),
    );
  }

  usable() {
    return this.dependencies.every((dependency) => {
      const instances = this.node.instances.instances(dependency);

      return (
        instances.length > 0 &&
        (!stateful(instances) || this.established.has(dependency))
      );
    });
  }

  private observe(dependency: string, event: WatchEvent) {
    if (event.type === "up") {
      if (event.instance.meta.phase === "owner") {
        this.established.add(dependency);
      }
      return;
    }

    if (this.node.instances.instances(dependency).length === 0) {
      this.established.delete(dependency);
    }
  }
}
