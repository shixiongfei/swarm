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
  test("add stores an instance", () => {
    const registry = new Registry(createEpoch());
    const instance = registry.add("math", "node-a", instanceMeta);

    assert.deepEqual(instance, { service: "math", nodeId: "node-a", meta: instanceMeta });
    assert.deepEqual(registry.lookup("math"), [instance]);
  });

  test("add appends multiple nodes for the same service", () => {
    const registry = new Registry(createEpoch());

    registry.add("math", "node-a", instanceMeta);
    registry.add("math", "node-b", instanceMeta);

    assert.deepEqual(
      registry.lookup("math").map((item) => item.nodeId),
      ["node-a", "node-b"],
    );
  });

  test("add updates the phase of a duplicate service", () => {
    const registry = new Registry(createEpoch());
    const events: WatchEvent[] = [];
    registry.watch("math", (event) => events.push(event));

    const candidate = { ...instanceMeta, stateful: true, phase: "candidate" } as const;
    const instance = registry.add("math", "node-a", candidate);
    const owner = { ...instanceMeta, stateful: true, phase: "owner" } as const;
    const updated = registry.add("math", "node-a", owner);

    assert.deepEqual(registry.lookup("math"), [updated]);
    assert.deepEqual(events, [
      { type: "up", instance },
      { type: "up", instance: updated },
    ]);
    assert.equal(registry.add("math", "node-a", owner), updated);
  });

  test("a draining registry keeps phase updates and rejects new instances", () => {
    const registry = new Registry(createEpoch());
    const candidate = registry.add("math", "node-a", {
      ...instanceMeta,
      phase: "candidate",
    });

    registry.drain();

    assert.throws(
      () => registry.add("math", "node-b", instanceMeta),
      (error: unknown) => error instanceof SwarmError && error.code === "CLOSED",
    );

    const owner = registry.add("math", "node-a", instanceMeta);

    assert.notEqual(owner, candidate);
    assert.equal(owner.meta.phase, "owner");
    assert.deepEqual(registry.remove("math", "node-a"), owner);
  });

  test("watch delivers the snapshot before increments", () => {
    const cases = [
      { service: "math", first: "math", second: "math", next: "math" },
      { service: undefined, first: "math", second: "echo", next: "text" },
    ] as const;

    for (const item of cases) {
      const registry = new Registry(createEpoch());
      const a = registry.add(item.first, "node-a", instanceMeta);
      const b = registry.add(item.second, "node-b", instanceMeta);
      const events: WatchEvent[] = [];
      const handler = (event: WatchEvent) => events.push(event);

      if (item.service === undefined) {
        registry.watch(handler);
      } else {
        registry.watch(item.service, handler);
      }

      const c = registry.add(item.next, "node-c", instanceMeta);

      assert.deepEqual(events, [
        { type: "up", instance: a },
        { type: "up", instance: b },
        { type: "up", instance: c },
      ]);
    }
  });

  test("remove emits down and drops the bucket", () => {
    const registry = new Registry(createEpoch());
    const events: WatchEvent[] = [];
    registry.watch("math", (event) => events.push(event));
    const instance = registry.add("math", "node-a", instanceMeta);

    registry.remove("math", "node-a");

    assert.deepEqual(events[1], { type: "down", instance });
    assert.deepEqual(registry.lookup("math"), []);
  });

  test("remove unknown service or node does nothing", () => {
    const registry = new Registry(createEpoch());
    const events: WatchEvent[] = [];
    registry.watch("math", (event) => events.push(event));
    registry.add("math", "node-a", instanceMeta);
    const before = events.length;

    registry.remove("nope", "node-a");
    registry.remove("math", "nope");

    assert.equal(events.length, before);
    assert.equal(registry.lookup("math").length, 1);
  });

  test("remove only drops the matching node", () => {
    const registry = new Registry(createEpoch());
    registry.add("math", "node-a", instanceMeta);
    registry.add("math", "node-b", instanceMeta);

    registry.remove("math", "node-a");

    assert.deepEqual(
      registry.lookup("math").map((item) => item.nodeId),
      ["node-b"],
    );
  });

  test("lookup returns a copy", () => {
    const registry = new Registry(createEpoch());
    registry.add("math", "node-a", instanceMeta);

    registry.lookup("math").pop();

    assert.equal(registry.lookup("math").length, 1);
  });

  test("lookup of an unknown service is empty", () => {
    const registry = new Registry(createEpoch());

    assert.deepEqual(registry.lookup("nope"), []);
  });

  test("has matches by service or by node", () => {
    const registry = new Registry(createEpoch());
    registry.add("math", "node-a", instanceMeta);

    assert.equal(registry.has("math"), true);
    assert.equal(registry.has("math", "node-a"), true);
    assert.equal(registry.has("math", "node-b"), false);
    assert.equal(registry.has("nope"), false);
  });

  test("owned counts only the instances that hold the owner phase", () => {
    const registry = new Registry(createEpoch());

    registry.add("math", "node-a", { ...instanceMeta, phase: "candidate" });

    assert.equal(registry.owned("math"), false);
    assert.equal(registry.owned("math", "node-a"), false);
    assert.equal(registry.owned("math", "nope"), false);
    assert.equal(registry.owned("nope"), false);

    registry.add("math", "node-b", instanceMeta);

    assert.equal(registry.owned("math"), true);
    assert.equal(registry.owned("math", "node-a"), false);
    assert.equal(registry.owned("math", "node-b"), true);
  });

  test("snapshot returns every instance in insertion order", () => {
    const registry = new Registry(createEpoch());

    registry.add("math", "node-a", instanceMeta);
    registry.add("echo", "node-b", instanceMeta);

    assert.deepEqual(registry.snapshot(), [
      { service: "math", nodeId: "node-a", meta: instanceMeta },
      { service: "echo", nodeId: "node-b", meta: instanceMeta },
    ]);
  });

  test("registrations filters by nodeId", () => {
    const registry = new Registry(createEpoch());

    registry.add("math", "node-a", instanceMeta);
    registry.add("echo", "node-b", instanceMeta);
    registry.add("text", "node-a", instanceMeta);

    assert.deepEqual(registry.registrations("node-a"), [
      { service: "math", nodeId: "node-a", meta: instanceMeta },
      { service: "text", nodeId: "node-a", meta: instanceMeta },
    ]);
    assert.deepEqual(registry.registrations("nope"), []);
  });

  test("drop removes every instance of one node and emits down for each", () => {
    const registry = new Registry(createEpoch());
    const events: WatchEvent[] = [];

    registry.watch("math", (event) => events.push(event));

    const a = registry.add("math", "node-a", instanceMeta);

    registry.add("echo", "node-a", instanceMeta);

    const b = registry.add("math", "node-b", instanceMeta);

    registry.drop("node-a");

    assert.deepEqual(
      registry.lookup("math").map((item) => item.nodeId),
      ["node-b"],
    );
    assert.deepEqual(registry.lookup("echo"), []);
    assert.deepEqual(events, [
      { type: "up", instance: a },
      { type: "up", instance: b },
      { type: "down", instance: a },
    ]);
  });

  test("unsubscribe stops delivery and is idempotent", () => {
    for (const service of ["math", undefined] as const) {
      const registry = new Registry(createEpoch());
      const events: WatchEvent[] = [];
      const handler = (event: WatchEvent) => events.push(event);
      const unsubscribe =
        service === undefined
          ? registry.watch(handler)
          : registry.watch(service, handler);

      registry.add("math", "node-a", instanceMeta);
      const before = events.length;

      unsubscribe();
      unsubscribe();
      registry.add("math", "node-b", instanceMeta);

      assert.equal(events.length, before);
    }
  });

  test("unsubscribe only removes its own registration", () => {
    const registry = new Registry(createEpoch());
    const first: WatchEvent[] = [];
    const second: WatchEvent[] = [];
    const unsubscribeFirst = registry.watch("math", (event) =>
      first.push(event),
    );
    registry.watch("math", (event) => second.push(event));

    unsubscribeFirst();
    registry.add("math", "node-a", instanceMeta);

    assert.equal(first.length, 0);
    assert.equal(second.length, 1);
  });

  test("a throwing watcher does not break add or other watchers", () => {
    for (const service of ["math", undefined] as const) {
      const registry = new Registry(createEpoch());
      const events: WatchEvent[] = [];
      const boom = () => {
        throw new Error("boom");
      };

      if (service === undefined) {
        registry.watch(boom);
        registry.watch((event) => events.push(event));
      } else {
        registry.watch(service, boom);
        registry.watch(service, (event) => events.push(event));
      }

      const instance = registry.add("math", "node-a", instanceMeta);

      assert.deepEqual(registry.lookup("math"), [instance]);
      assert.deepEqual(events, [{ type: "up", instance }]);
    }
  });

  test("a throwing watcher does not break the snapshot", () => {
    for (const service of ["math", undefined] as const) {
      const registry = new Registry(createEpoch());
      const boom = () => {
        throw new Error("boom");
      };

      registry.add("math", "node-a", instanceMeta);

      assert.doesNotThrow(() => {
        if (service === undefined) {
          registry.watch(boom);
        } else {
          registry.watch(service, boom);
        }
      });
    }
  });

  test("global watch receives down events", () => {
    const registry = new Registry(createEpoch());
    const events: WatchEvent[] = [];
    const instance = registry.add("math", "node-a", instanceMeta);

    registry.watch((event) => events.push(event));
    registry.remove("math", "node-a");

    assert.deepEqual(events, [
      { type: "up", instance },
      { type: "down", instance },
    ]);
  });

  test("global and service watchers both receive events", () => {
    const registry = new Registry(createEpoch());
    const globalEvents: WatchEvent[] = [];
    const serviceEvents: WatchEvent[] = [];

    registry.watch((event) => globalEvents.push(event));
    registry.watch("math", (event) => serviceEvents.push(event));

    const instance = registry.add("math", "node-a", instanceMeta);
    registry.remove("math", "node-a");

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
      const events: WatchEvent[] = [];
      const handler = (event: WatchEvent) => events.push(event);

      if (service === undefined) {
        registry.watch(handler);
      } else {
        registry.watch("math", handler);
        registry.watch("echo", handler);
      }

      const a = registry.add("math", "node-a", instanceMeta);
      const b = registry.add("echo", "node-b", instanceMeta);

      registry.close();
      registry.close();

      assert.deepEqual(events, [
        { type: "up", instance: a },
        { type: "up", instance: b },
        { type: "down", instance: a },
        { type: "down", instance: b },
      ]);

      assert.throws(
        () => registry.add("math", "node-c", instanceMeta),
        (err: SwarmError) => err.kind === "rejected",
      );
      assert.equal(events.length, 4);
    }
  });

  test("close clears the table and removes listeners", () => {
    const registry = new Registry(createEpoch());
    const events: WatchEvent[] = [];
    registry.watch("math", (event) => events.push(event));

    registry.close();
    assert.deepEqual(registry.lookup("math"), []);
    assert.deepEqual(registry.snapshot(), []);
    assert.deepEqual(registry.registrations("node-a"), []);

    assert.throws(
      () => registry.add("math", "node-a", instanceMeta),
      (err: SwarmError) => err.kind === "rejected",
    );
    assert.throws(
      () => registry.remove("math", "node-a"),
      (err: SwarmError) => err.kind === "rejected",
    );
    assert.throws(
      () => registry.drop("node-a"),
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
    let error: SwarmError | undefined;

    registry.watch("math", (event) => {
      if (event.type !== "down") {
        return;
      }

      try {
        registry.add("math", "node-b", instanceMeta);
      } catch (err) {
        error = err as SwarmError;
      }
    });

    registry.add("math", "node-a", instanceMeta);
    registry.close();

    assert.equal(error !== undefined && error.kind === "rejected", true);
    assert.deepEqual(registry.lookup("math"), []);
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
