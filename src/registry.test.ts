/*
 * registry.test.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { createEpoch } from "./epoch.ts";
import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { Registry, sameMeta } from "./registry.ts";
import { instanceMeta } from "./testutil.ts";
import { SwarmError } from "./errors.ts";
import type { WatchEvent } from "./registry.ts";

describe("Registry", () => {
  test("assert stores an instance", () => {
    const registry = new Registry(createEpoch());
    const source = {};
    const instance = registry.assert(source, "math", "node-a", instanceMeta);

    assert.deepEqual(instance, {
      service: "math",
      nodeId: "node-a",
      meta: instanceMeta,
    });
    assert.deepEqual(registry.instances("math"), [instance]);
    assert.deepEqual(registry.instances(), [instance]);
  });

  test("assert appends multiple nodes for the same service", () => {
    const registry = new Registry(createEpoch());
    const source = {};

    registry.assert(source, "math", "node-a", instanceMeta);
    registry.assert(source, "math", "node-b", instanceMeta);

    assert.deepEqual(
      registry.instances("math").map((item) => item.nodeId),
      ["node-a", "node-b"],
    );
  });

  test("assert updates the phase of a duplicate service", () => {
    const registry = new Registry(createEpoch());
    const source = {};
    const events: WatchEvent[] = [];
    registry.watch("math", (event) => events.push(event));

    const candidate = { ...instanceMeta, stateful: true, phase: "candidate" } as const;
    const instance = registry.assert(source, "math", "node-a", candidate);
    const owner = { ...instanceMeta, stateful: true, phase: "owner" } as const;
    const updated = registry.assert(source, "math", "node-a", owner);

    assert.deepEqual(registry.instances("math"), [updated]);
    assert.deepEqual(events, [
      { type: "up", instance },
      { type: "up", instance: updated },
    ]);
    assert.equal(registry.assert(source, "math", "node-a", owner), updated);
  });

  test("draining a source rejects new instances but keeps updates", () => {
    const registry = new Registry(createEpoch());
    const source = {};
    const candidate = registry.assert(source, "math", "node-a", {
      ...instanceMeta,
      phase: "candidate",
    });

    registry.drain(source);

    assert.throws(
      () => registry.assert(source, "math", "node-b", instanceMeta),
      (error: unknown) => error instanceof SwarmError && error.code === "CLOSED",
    );

    const owner = registry.assert(source, "math", "node-a", instanceMeta);

    assert.notEqual(owner, candidate);
    assert.equal(owner.meta.phase, "owner");
    assert.deepEqual(registry.retract(source, "math", "node-a"), owner);
  });

  test("a drained source does not block other sources", () => {
    const registry = new Registry(createEpoch());
    const drained = {};
    const live = {};

    registry.assert(drained, "math", "node-a", instanceMeta);
    registry.drain(drained);
    registry.assert(live, "math", "node-b", instanceMeta);

    assert.deepEqual(
      registry.instances("math").map((item) => item.nodeId),
      ["node-a", "node-b"],
    );
  });

  test("watch delivers the snapshot before increments", () => {
    const cases = [
      { service: "math", first: "math", second: "math", next: "math" },
      { service: undefined, first: "math", second: "echo", next: "text" },
    ] as const;

    for (const item of cases) {
      const registry = new Registry(createEpoch());
      const source = {};
      const a = registry.assert(source, item.first, "node-a", instanceMeta);
      const b = registry.assert(source, item.second, "node-b", instanceMeta);
      const events: WatchEvent[] = [];
      const handler = (event: WatchEvent) => events.push(event);

      if (item.service === undefined) {
        registry.watch(handler);
      } else {
        registry.watch(item.service, handler);
      }

      const c = registry.assert(source, item.next, "node-c", instanceMeta);

      assert.deepEqual(events, [
        { type: "up", instance: a },
        { type: "up", instance: b },
        { type: "up", instance: c },
      ]);
    }
  });

  test("retract emits down and drops the bucket", () => {
    const registry = new Registry(createEpoch());
    const source = {};
    const events: WatchEvent[] = [];
    registry.watch("math", (event) => events.push(event));
    const instance = registry.assert(source, "math", "node-a", instanceMeta);

    registry.retract(source, "math", "node-a");

    assert.deepEqual(events[1], { type: "down", instance });
    assert.deepEqual(registry.instances("math"), []);
  });

  test("retract unknown service or source does nothing", () => {
    const registry = new Registry(createEpoch());
    const source = {};
    const other = {};
    const events: WatchEvent[] = [];
    registry.watch("math", (event) => events.push(event));
    registry.assert(source, "math", "node-a", instanceMeta);
    const before = events.length;

    assert.equal(registry.retract(other, "nope", "node-a"), undefined);
    assert.equal(registry.retract(other, "math", "node-a"), undefined);
    assert.equal(registry.retract(source, "nope", "node-a"), undefined);
    assert.equal(registry.retract(source, "math", "nope"), undefined);

    assert.equal(events.length, before);
    assert.equal(registry.instances("math").length, 1);
  });

  test("retract only drops the matching node", () => {
    const registry = new Registry(createEpoch());
    const source = {};
    registry.assert(source, "math", "node-a", instanceMeta);
    registry.assert(source, "math", "node-b", instanceMeta);

    registry.retract(source, "math", "node-a");

    assert.deepEqual(
      registry.instances("math").map((item) => item.nodeId),
      ["node-b"],
    );
  });

  test("instances returns a copy", () => {
    const registry = new Registry(createEpoch());
    const source = {};
    registry.assert(source, "math", "node-a", instanceMeta);

    registry.instances("math").pop();

    assert.equal(registry.instances("math").length, 1);
  });

  test("instances of an unknown service is empty", () => {
    const registry = new Registry(createEpoch());

    assert.deepEqual(registry.instances("nope"), []);
  });

  test("instances returns every instance in insertion order", () => {
    const registry = new Registry(createEpoch());
    const source = {};

    registry.assert(source, "math", "node-a", instanceMeta);
    registry.assert(source, "echo", "node-b", instanceMeta);

    assert.deepEqual(registry.instances(), [
      { service: "math", nodeId: "node-a", meta: instanceMeta },
      { service: "echo", nodeId: "node-b", meta: instanceMeta },
    ]);
  });

  test("unsubscribe stops delivery and is idempotent", () => {
    for (const service of ["math", undefined] as const) {
      const registry = new Registry(createEpoch());
      const source = {};
      const events: WatchEvent[] = [];
      const handler = (event: WatchEvent) => events.push(event);
      const unsubscribe =
        service === undefined
          ? registry.watch(handler)
          : registry.watch(service, handler);

      registry.assert(source, "math", "node-a", instanceMeta);
      const before = events.length;

      unsubscribe();
      unsubscribe();
      registry.assert(source, "math", "node-b", instanceMeta);

      assert.equal(events.length, before);
    }
  });

  test("unsubscribe only removes its own registration", () => {
    const registry = new Registry(createEpoch());
    const source = {};
    const first: WatchEvent[] = [];
    const second: WatchEvent[] = [];
    const unsubscribeFirst = registry.watch("math", (event) =>
      first.push(event),
    );
    registry.watch("math", (event) => second.push(event));

    unsubscribeFirst();
    registry.assert(source, "math", "node-a", instanceMeta);

    assert.equal(first.length, 0);
    assert.equal(second.length, 1);
  });

  test("a throwing watcher is reported on every path and keeps delivering", () => {
    for (const scope of ["global", "service", "source"] as const) {
      for (const replay of [false, true] as const) {
        const errors: unknown[] = [];
        const registry = new Registry(createEpoch(), (error) =>
          errors.push(error),
        );
        const source = {};
        const events: WatchEvent[] = [];
        const boom = () => {
          throw new Error("boom");
        };
        const watch = (handler: (event: WatchEvent) => void) => {
          if (scope === "global") {
            return registry.watch(handler);
          }

          if (scope === "service") {
            return registry.watch("math", handler);
          }

          return registry.watchSource(source, handler);
        };
        const replayed = replay
          ? registry.assert(source, "math", "node-a", instanceMeta)
          : undefined;

        assert.doesNotThrow(() => {
          watch(boom);
          watch((event) => events.push(event));
        });

        const instance =
          replayed ?? registry.assert(source, "math", "node-a", instanceMeta);

        assert.deepEqual(registry.instances("math"), [instance]);
        assert.deepEqual(events, [{ type: "up", instance }]);
        assert.deepEqual(
          errors.map((error) => (error as Error).message),
          ["boom"],
        );
      }
    }
  });

  test("global watch receives down events", () => {
    const registry = new Registry(createEpoch());
    const source = {};
    const events: WatchEvent[] = [];
    const instance = registry.assert(source, "math", "node-a", instanceMeta);

    registry.watch((event) => events.push(event));
    registry.retract(source, "math", "node-a");

    assert.deepEqual(events, [
      { type: "up", instance },
      { type: "down", instance },
    ]);
  });

  test("global and service watchers both receive events", () => {
    const registry = new Registry(createEpoch());
    const source = {};
    const globalEvents: WatchEvent[] = [];
    const serviceEvents: WatchEvent[] = [];

    registry.watch((event) => globalEvents.push(event));
    registry.watch("math", (event) => serviceEvents.push(event));

    const instance = registry.assert(source, "math", "node-a", instanceMeta);
    registry.retract(source, "math", "node-a");

    assert.deepEqual(globalEvents, [
      { type: "up", instance },
      { type: "down", instance },
    ]);
    assert.deepEqual(serviceEvents, [
      { type: "up", instance },
      { type: "down", instance },
    ]);
  });

  test("close emits down for every instance", () => {
    for (const service of ["math", undefined] as const) {
      const registry = new Registry(createEpoch());
      const source = {};
      const events: WatchEvent[] = [];
      const handler = (event: WatchEvent) => events.push(event);

      if (service === undefined) {
        registry.watch(handler);
      } else {
        registry.watch("math", handler);
        registry.watch("echo", handler);
      }

      const a = registry.assert(source, "math", "node-a", instanceMeta);
      const b = registry.assert(source, "echo", "node-b", instanceMeta);

      registry.close();
      registry.close();

      assert.deepEqual(events, [
        { type: "up", instance: a },
        { type: "up", instance: b },
        { type: "down", instance: a },
        { type: "down", instance: b },
      ]);

      assert.throws(
        () => registry.assert(source, "math", "node-c", instanceMeta),
        (err: SwarmError) => err.kind === "rejected",
      );
      assert.equal(events.length, 4);
    }
  });

  test("close clears the table and removes listeners", () => {
    const registry = new Registry(createEpoch());
    const source = {};
    const events: WatchEvent[] = [];
    registry.watch("math", (event) => events.push(event));

    registry.close();

    assert.deepEqual(registry.instances("math"), []);
    assert.deepEqual(registry.instances(), []);

    assert.throws(
      () => registry.assert(source, "math", "node-a", instanceMeta),
      (err: SwarmError) => err.kind === "rejected",
    );
    assert.throws(
      () => registry.watch("math", () => {}),
      (err: SwarmError) => err.kind === "rejected",
    );
    assert.equal(events.length, 0);
  });

  test("close rejects re-entry from a down watcher", () => {
    const registry = new Registry(createEpoch());
    const source = {};
    let error: SwarmError | undefined;

    registry.watch("math", (event) => {
      if (event.type !== "down") {
        return;
      }

      try {
        registry.assert(source, "math", "node-b", instanceMeta);
      } catch (err) {
        error = err as SwarmError;
      }
    });

    registry.assert(source, "math", "node-a", instanceMeta);
    registry.close();

    assert.equal(error !== undefined && error.kind === "rejected", true);
    assert.deepEqual(registry.instances("math"), []);
  });
});

describe("Registry sources", () => {
  test("an instance stays up while any source still claims it", () => {
    const registry = new Registry(createEpoch());
    const a = {};
    const b = {};
    const events: WatchEvent[] = [];

    registry.watch((event) => events.push(event));

    registry.assert(a, "math", "node-x", instanceMeta);
    registry.assert(b, "math", "node-x", instanceMeta);

    assert.equal(registry.instances("math").length, 1);

    registry.retract(a, "math", "node-x");

    assert.equal(registry.instances("math").some((item) => item.nodeId === "node-x"), true);
    assert.equal(events.filter((event) => event.type === "down").length, 0);

    registry.retract(b, "math", "node-x");

    assert.equal(registry.instances("math").some((item) => item.nodeId === "node-x"), false);
    assert.equal(events.filter((event) => event.type === "down").length, 1);
  });

  test("from scopes queries to one source", () => {
    const registry = new Registry(createEpoch());
    const a = {};
    const b = {};

    registry.assert(a, "math", "node-x", instanceMeta);
    registry.assert(b, "math", "node-y", instanceMeta);
    registry.assert(b, "math", "node-x", instanceMeta);

    assert.deepEqual(
      registry.from(a).map((item) => item.nodeId),
      ["node-x"],
    );
    assert.deepEqual(
      registry.from(b, "math").map((item) => item.nodeId),
      ["node-x", "node-y"],
    );
  });

  test("re-asserting identical meta from the same source does not repeat up", () => {
    const registry = new Registry(createEpoch());
    const a = {};
    const events: WatchEvent[] = [];

    registry.watchSource(a, (event) => events.push(event));

    registry.assert(a, "math", "node-x", instanceMeta);
    registry.assert(a, "math", "node-x", instanceMeta);

    assert.equal(events.length, 1);
  });

  test("watchSource is scoped to one source and service", () => {
    const registry = new Registry(createEpoch());
    const a = {};
    const b = {};
    const events: WatchEvent[] = [];

    registry.watchSource(a, "math", (event) => events.push(event));
    registry.assert(b, "math", "node-x", instanceMeta);
    registry.assert(a, "echo", "node-x", instanceMeta);
    registry.assert(a, "math", "node-x", instanceMeta);

    assert.deepEqual(
      events.map((event) => event.instance.service),
      ["math"],
    );
  });

  test("forget removes every claim of a source", () => {
    const registry = new Registry(createEpoch());
    const a = {};

    registry.assert(a, "math", "node-x", instanceMeta);
    registry.assert(a, "math", "node-y", instanceMeta);

    registry.forget(a);

    assert.deepEqual(registry.instances(), []);
  });

  test("a phase change from one source updates the shared instance", () => {
    const registry = new Registry(createEpoch());
    const a = {};
    const events: WatchEvent[] = [];

    registry.watch((event) => events.push(event));

    registry.assert(a, "math", "node-x", instanceMeta);
    registry.assert(a, "math", "node-x", {
      ...instanceMeta,
      phase: "candidate",
    });

    assert.equal(
      registry.instances("math").some(
        (instance) => instance.meta.phase === "owner",
      ),
      false,
    );
    assert.equal(events.filter((event) => event.type === "up").length, 2);
  });

  test("each source keeps its own meta for the same instance", () => {
    const registry = new Registry(createEpoch());
    const a = {};
    const b = {};
    const candidate = { ...instanceMeta, phase: "candidate" } as const;

    registry.assert(a, "math", "node-x", candidate);
    registry.assert(b, "math", "node-x", instanceMeta);

    assert.deepEqual(registry.from(a, "math"), [
      { service: "math", nodeId: "node-x", meta: candidate },
    ]);
    assert.deepEqual(registry.from(b, "math"), [
      { service: "math", nodeId: "node-x", meta: instanceMeta },
    ]);
    assert.deepEqual(registry.instances("math"), [
      { service: "math", nodeId: "node-x", meta: instanceMeta },
    ]);
  });

  test("the global view follows the strongest source claim", () => {
    const registry = new Registry(createEpoch());
    const a = {};
    const b = {};
    const candidate = { ...instanceMeta, phase: "candidate" } as const;
    const events: WatchEvent[] = [];

    registry.watch((event) => events.push(event));
    registry.watchSource(a, "math", (event) => events.push(event));

    registry.assert(a, "math", "node-x", candidate);
    registry.assert(b, "math", "node-x", instanceMeta);

    assert.deepEqual(events, [
      { type: "up", instance: { service: "math", nodeId: "node-x", meta: candidate } },
      { type: "up", instance: { service: "math", nodeId: "node-x", meta: candidate } },
      { type: "up", instance: { service: "math", nodeId: "node-x", meta: instanceMeta } },
    ]);

    registry.retract(b, "math", "node-x");

    assert.deepEqual(registry.instances("math"), [
      { service: "math", nodeId: "node-x", meta: candidate },
    ]);
    assert.deepEqual(events.at(-1), {
      type: "up",
      instance: { service: "math", nodeId: "node-x", meta: candidate },
    });
  });

  test("a claim that does not change the global view emits only source events", () => {
    const registry = new Registry(createEpoch());
    const a = {};
    const b = {};
    const candidate = { ...instanceMeta, phase: "candidate" } as const;
    const global: WatchEvent[] = [];
    const scoped: WatchEvent[] = [];

    registry.assert(a, "math", "node-x", instanceMeta);
    registry.assert(b, "math", "node-x", candidate);
    registry.watch((event) => global.push(event));
    registry.watchSource(b, "math", (event) => scoped.push(event));

    const beforeGlobal = global.length;

    registry.assert(b, "math", "node-x", instanceMeta);

    assert.equal(global.length, beforeGlobal);
    assert.deepEqual(scoped, [
      { type: "up", instance: { service: "math", nodeId: "node-x", meta: candidate } },
      { type: "up", instance: { service: "math", nodeId: "node-x", meta: instanceMeta } },
    ]);
  });

  test("equal phase and startup keeps the first claim", () => {
    const registry = new Registry(createEpoch());
    const first = {};
    const second = {};
    const statelessMeta = { ...instanceMeta, stateful: false };
    const statefulMeta = { ...instanceMeta, stateful: true };

    registry.assert(first, "math", "node-x", statelessMeta);
    registry.assert(second, "math", "node-x", statefulMeta);

    assert.deepEqual(registry.instances("math"), [
      { service: "math", nodeId: "node-x", meta: statelessMeta },
    ]);

    registry.retract(first, "math", "node-x");

    assert.deepEqual(registry.instances("math"), [
      { service: "math", nodeId: "node-x", meta: statefulMeta },
    ]);
  });

  test("watchSource rejects after close", () => {
    const registry = new Registry(createEpoch());
    const source = {};

    registry.close();

    assert.throws(
      () => registry.watchSource(source, () => {}),
      (error: SwarmError) => error.kind === "rejected",
    );
  });
});

describe("sameMeta", () => {
  test("compares the three meta fields", () => {
    assert.equal(sameMeta(instanceMeta, { ...instanceMeta }), true);
    assert.equal(sameMeta(instanceMeta, { ...instanceMeta, phase: "candidate" }), false);
    assert.equal(sameMeta(instanceMeta, { ...instanceMeta, startup: 1 }), false);
    assert.equal(sameMeta(instanceMeta, { ...instanceMeta, stateful: true }), false);
  });
});
