/*
 * watcher.test.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { describe, test } from "node:test";
import { Registry } from "./registry.ts";
import { Watcher } from "./watcher.ts";
import { createEpoch } from "./epoch.ts";
import { instanceMeta } from "./testutil.ts";
import type { InstanceMeta, WatchEvent } from "./registry.ts";

describe("Watcher", () => {
  test("removeSource keeps an instance another source still reports", () => {
    for (const service of ["math", undefined] as const) {
      const watcher = new Watcher(createEpoch());
      const local = new Registry(createEpoch());
      const peer = new Registry(createEpoch());
      const events: WatchEvent[] = [];
      const handler = (event: WatchEvent) => events.push(event);

      watcher.addSource(local);
      watcher.addSource(peer);

      if (service === undefined) {
        watcher.watch(handler);
      } else {
        watcher.watch(service, handler);
      }

      local.add("math", "node-a", instanceMeta);
      peer.add("math", "node-a", instanceMeta);
      peer.add("math", "node-b", instanceMeta);
      watcher.removeSource(local);

      assert.deepEqual(events, [
        { type: "up", instance: { service: "math", nodeId: "node-a", meta: instanceMeta } },
        { type: "up", instance: { service: "math", nodeId: "node-b", meta: instanceMeta } },
      ]);

      peer.remove("math", "node-a");

      assert.deepEqual(events, [
        { type: "up", instance: { service: "math", nodeId: "node-a", meta: instanceMeta } },
        { type: "up", instance: { service: "math", nodeId: "node-b", meta: instanceMeta } },
        { type: "down", instance: { service: "math", nodeId: "node-a", meta: instanceMeta } },
      ]);
    }
  });

  test("removeSource emits down once and is idempotent", () => {
    for (const service of ["math", undefined] as const) {
      const watcher = new Watcher(createEpoch());
      const source = new Registry(createEpoch());
      const events: WatchEvent[] = [];
      const handler = (event: WatchEvent) => events.push(event);

      watcher.addSource(source);

      if (service === undefined) {
        watcher.watch(handler);
      } else {
        watcher.watch(service, handler);
      }

      source.add("math", "node-a", instanceMeta);

      watcher.removeSource(source);
      watcher.removeSource(source);

      assert.deepEqual(events, [
        { type: "up", instance: { service: "math", nodeId: "node-a", meta: instanceMeta } },
        { type: "down", instance: { service: "math", nodeId: "node-a", meta: instanceMeta } },
      ]);
    }
  });

  test("global watch replays observed instances", () => {
    const watcher = new Watcher(createEpoch());
    const source = new Registry(createEpoch());
    source.add("math", "node-a", instanceMeta);

    watcher.addSource(source);

    const events: WatchEvent[] = [];
    watcher.watch((event) => events.push(event));

    assert.deepEqual(events, [
      { type: "up", instance: { service: "math", nodeId: "node-a", meta: instanceMeta } },
    ]);
  });

  test("addSource replays the source into existing watchers", () => {
    const watcher = new Watcher(createEpoch());
    const source = new Registry(createEpoch());
    const events: WatchEvent[] = [];

    watcher.watch((event) => events.push(event));

    source.add("math", "node-a", instanceMeta);
    watcher.addSource(source);

    assert.deepEqual(events, [
      { type: "up", instance: { service: "math", nodeId: "node-a", meta: instanceMeta } },
    ]);
  });

  test("global unsubscribe stops delivery", () => {
    const watcher = new Watcher(createEpoch());
    const source = new Registry(createEpoch());
    const events: WatchEvent[] = [];
    const unsubscribe = watcher.watch((event) => events.push(event));

    watcher.addSource(source);
    source.add("math", "node-a", instanceMeta);
    const before = events.length;

    unsubscribe();
    unsubscribe();
    source.add("math", "node-b", instanceMeta);

    assert.equal(events.length, before);
  });

  test("global and service watchers are independent", () => {
    const watcher = new Watcher(createEpoch());
    const source = new Registry(createEpoch());
    const globalEvents: WatchEvent[] = [];
    const serviceEvents: WatchEvent[] = [];

    watcher.addSource(source);
    watcher.watch((event) => globalEvents.push(event));
    watcher.watch("math", (event) => serviceEvents.push(event));

    source.add("echo", "node-a", instanceMeta);

    assert.deepEqual(globalEvents, [
      { type: "up", instance: { service: "echo", nodeId: "node-a", meta: instanceMeta } },
    ]);
    assert.deepEqual(serviceEvents, []);
  });

  test("instances returns every observed instance, or one service bucket", () => {
    const watcher = new Watcher(createEpoch());
    const source = new Registry(createEpoch());

    watcher.addSource(source);
    source.add("math", "node-a", instanceMeta);
    source.add("echo", "node-b", instanceMeta);

    assert.deepEqual(watcher.instances(), [
      { service: "math", nodeId: "node-a", meta: instanceMeta },
      { service: "echo", nodeId: "node-b", meta: instanceMeta },
    ]);
    assert.deepEqual(watcher.instances("math"), [
      { service: "math", nodeId: "node-a", meta: instanceMeta },
    ]);
    assert.deepEqual(watcher.instances("nope"), []);
  });

  test("owners keeps only the instances that hold the owner phase", () => {
    const watcher = new Watcher(createEpoch());
    const source = new Registry(createEpoch());

    watcher.addSource(source);
    source.add("math", "node-a", { ...instanceMeta, phase: "candidate" });
    source.add("math", "node-b", instanceMeta);

    assert.deepEqual(watcher.owners("math"), [
      { service: "math", nodeId: "node-b", meta: instanceMeta },
    ]);
    assert.deepEqual(watcher.owners("nope"), []);
  });

  test("hands out the instance as it was when the change happened", () => {
    const watcher = new Watcher(createEpoch());
    const source = new Registry(createEpoch());
    const seen: string[] = [];
    const candidate: InstanceMeta = {
      stateful: false,
      startup: 0,
      phase: "candidate",
    };

    watcher.addSource(source);
    watcher.watch("math", (event) => seen.push(event.instance.service));
    source.add("math", "node-a", candidate);

    const listed = watcher.instances("math")[0];

    source.add("math", "node-a", instanceMeta);
    source.add("echo", "node-b", instanceMeta);

    assert.equal(listed.meta.phase, "candidate");
    assert.equal(watcher.instances("math")[0].meta.phase, "owner");
    assert.deepEqual(seen, ["math", "math"]);
    assert.deepEqual(watcher.instances(), [
      { service: "math", nodeId: "node-a", meta: instanceMeta },
      { service: "echo", nodeId: "node-b", meta: instanceMeta },
    ]);
    assert.deepEqual(source.snapshot(), [
      { service: "math", nodeId: "node-a", meta: instanceMeta },
      { service: "echo", nodeId: "node-b", meta: instanceMeta },
    ]);
  });

  test("close emits down to global and service watchers", () => {
    const watcher = new Watcher(createEpoch());
    const source = new Registry(createEpoch());
    const globalEvents: WatchEvent[] = [];
    const mathEvents: WatchEvent[] = [];

    watcher.addSource(source);
    watcher.watch((event) => globalEvents.push(event));
    watcher.watch("math", (event) => mathEvents.push(event));

    source.add("math", "node-a", instanceMeta);
    watcher.close();
    source.add("echo", "node-b", instanceMeta);

    const up = { type: "up", instance: { service: "math", nodeId: "node-a", meta: instanceMeta } };
    const down = {
      type: "down",
      instance: { service: "math", nodeId: "node-a", meta: instanceMeta },
    };

    assert.deepEqual(globalEvents, [up, down]);
    assert.deepEqual(mathEvents, [up, down]);
    assert.deepEqual(watcher.instances(), []);
  });

  test("a parent abort closes the watcher", () => {
    const root = createEpoch();
    const watcher = new Watcher(root.child());
    const source = new Registry(createEpoch());
    const events: WatchEvent[] = [];

    watcher.addSource(source);
    watcher.watch((event) => events.push(event));

    source.add("math", "node-a", instanceMeta);
    root.abort();
    source.add("echo", "node-b", instanceMeta);

    assert.deepEqual(
      events.map((event) => `${event.type}:${event.instance.service}`),
      ["up:math", "down:math"],
    );
    assert.deepEqual(watcher.instances(), []);
  });

  test("unsubscribing inside a handler does not skip the next one", () => {
    const watcher = new Watcher(createEpoch());
    const source = new Registry(createEpoch());
    const service: string[] = [];
    const global: string[] = [];

    watcher.addSource(source);

    const unsubscribeService = watcher.watch("math", () => {
      service.push("first");
      unsubscribeService();
    });

    watcher.watch("math", () => service.push("second"));

    const unsubscribeGlobal = watcher.watch(() => {
      global.push("first");
      unsubscribeGlobal();
    });

    watcher.watch(() => global.push("second"));

    source.add("math", "node-a", instanceMeta);

    assert.deepEqual(service, ["first", "second"]);
    assert.deepEqual(global, ["first", "second"]);
  });

  test("addSource ignores a duplicate source", () => {
    const watcher = new Watcher(createEpoch());
    const source = new Registry(createEpoch());
    const events: WatchEvent[] = [];

    watcher.addSource(source);
    watcher.addSource(source);
    watcher.watch("math", (event) => events.push(event));
    watcher.removeSource(source);

    source.add("math", "node-a", instanceMeta);

    assert.deepEqual(events, []);
  });

  test("a throwing watch handler crashes the process", () => {
    const script = `
import { Watcher } from "./watcher.ts";
import { NodeLocal } from "./nodelocal.ts";
import { createEpoch } from "./epoch.ts";
import { register } from "./testutil.ts";

const local = new NodeLocal("local-node", createEpoch());
const watcher = new Watcher(createEpoch());

watcher.addSource(local);
watcher.watch("math", () => {
  throw new Error("boom-watch");
});

register(local, "math", { add: (a, b) => a + b });

setTimeout(() => console.log("survived"), 100);
`;

    const result = spawnSync(
      process.execPath,
      ["--input-type=module", "-e", script],
      {
        cwd: new URL(".", import.meta.url),
        encoding: "utf8",
        timeout: 10000,
      },
    );

    assert.notEqual(result.status, 0);
    assert.match(result.stderr, /boom-watch/);
    assert.doesNotMatch(result.stdout, /survived/);
  });

  test("a custom onError receives what a watch handler throws", () => {
    const errors: unknown[] = [];
    const watcher = new Watcher(createEpoch(), (error) => errors.push(error));
    const local = new Registry(createEpoch());
    const global: WatchEvent["type"][] = [];

    watcher.addSource(local);
    watcher.watch("math", () => {
      throw new Error("boom-watch");
    });
    watcher.watch((event) => global.push(event.type));

    local.add("math", "node-a", instanceMeta);
    local.remove("math", "node-a");

    assert.deepEqual(errors.map((error) => (error as Error).message), [
      "boom-watch",
      "boom-watch",
    ]);
    assert.deepEqual(global, ["up", "down"]);
  });
});
