/*
 * nodelocal.test.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { spawnSync } from "node:child_process";
import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { createEpoch } from "./epoch.ts";
import { NodeLocal } from "./nodelocal.ts";
import { Registry } from "./registry.ts";
import type { CallContext } from "./nodelocal.ts";
import type { SwarmError } from "./errors.ts";
import type { WatchEvent } from "./registry.ts";
import { instanceMeta, register } from "./testutil.ts";

const ctx: CallContext = {
  from: "node-a",
  signal: new AbortController().signal,
};

function makeLocal() {
  return new NodeLocal("node-a", createEpoch(), new Registry(createEpoch()));
}

describe("NodeLocal", () => {
  test("register returns an instance owned by the node", () => {
    const local = makeLocal();
    const instance = register(local, "math", { add: () => 1 }, instanceMeta);

    assert.deepEqual(instance, {
      service: "math",
      nodeId: "node-a",
      meta: instanceMeta,
    });
    assert.equal(local.hasMethod("math", "add"), true);
  });

  test("register replaces a duplicate service without disposing the old methods", () => {
    const local = makeLocal();
    let disposed = 0;
    const previous = {
      add: () => 0,
      [Symbol.dispose]: () => {
        disposed += 1;
      },
    };

    register(local, "math", previous);
    register(local, "math", { add: () => 1 });

    assert.equal(local.call("math", "add", ctx, []), 1);

    register(local, "math", previous);

    assert.equal(disposed, 0);
    assert.equal(local.call("math", "add", ctx, []), 0);
  });

  test("unregister returns the removed instance and leaves other services", () => {
    const local = makeLocal();
    const instance = register(local, "math", { add: () => 1 });

    register(local, "echo", { ping: () => "pong" });

    assert.deepEqual(local.unregister("math"), instance);
    assert.equal(local.hasMethod("math", "add"), false);
    assert.equal(local.hasMethod("echo", "ping"), true);
    assert.equal(local.unregister("math"), undefined);
    assert.equal(local.unregister("nope"), undefined);
  });

  test("registrations returns the instances of the node", () => {
    const local = makeLocal();

    register(local, "math", { add: () => 1 });
    register(local, "echo", { ping: () => "pong" });

    assert.deepEqual(local.registrations(), [
      { service: "math", nodeId: "node-a", meta: instanceMeta },
      { service: "echo", nodeId: "node-a", meta: instanceMeta },
    ]);
  });

  test("global watch replays registrations and receives updates", () => {
    const local = makeLocal();
    const math = register(local, "math", { add: () => 1 });
    const events: WatchEvent[] = [];

    local.watch((event) => events.push(event));

    const echo = register(local, "echo", { ping: () => "pong" });

    local.unregister("math");

    assert.deepEqual(events, [
      { type: "up", instance: math },
      { type: "up", instance: echo },
      { type: "down", instance: math },
    ]);
  });

  test("call runs handlers with the context and awaits async results", async () => {
    const local = makeLocal();
    let received: unknown[] | undefined;
    let from: string | undefined;

    register(local, "echo", {
      count: (context, ...args: unknown[]) => {
        received = args;
        from = context.from;
        return args.length;
      },
    });

    assert.equal(await local.call("echo", "count", ctx, [1, 2]), 2);
    assert.deepEqual(received, [1, 2]);
    assert.equal(from, "node-a");

    register(local, "math", {
      add: async (_context, a: number, b: number) => a + b,
    });

    assert.equal(await local.call("math", "add", ctx, [2, 3]), 5);
  });

  test("call rejects unknown services, methods, and inherited properties", () => {
    const local = makeLocal();

    register(local, "math", { add: () => 0 });

    assert.throws(
      () => local.call("nope", "add", ctx, []),
      (err: SwarmError) => err.kind === "not-found",
    );
    assert.throws(
      () => local.call("math", "nope", ctx, []),
      (err: SwarmError) => err.kind === "not-found",
    );
    assert.throws(
      () => local.call("math", "toString", ctx, []),
      (err: SwarmError) => err.kind === "not-found",
    );
  });

  test("call maps a handler exception", async () => {
    const local = makeLocal();
    const syncFailure = new Error("sync boom");
    const asyncFailure = new Error("async boom");
    const thenableFailure = new Error("thenable boom");

    register(local, "boom", {
      syncFail: () => {
        throw syncFailure;
      },
      asyncFail: async () => {
        throw asyncFailure;
      },
      thenableFail: () => ({
        then: (_resolve: unknown, reject: (error: unknown) => void) => {
          reject(thenableFailure);
        },
      }),
    });

    assert.throws(
      () => local.call("boom", "syncFail", ctx, []),
      (err: SwarmError) =>
        err.code === "FAILED" &&
        err.message === "sync boom" &&
        err.cause === syncFailure,
    );

    await assert.rejects(
      local.call("boom", "asyncFail", ctx, []),
      (err: SwarmError) =>
        err.code === "FAILED" &&
        err.message === "async boom" &&
        err.cause === asyncFailure,
    );

    await assert.rejects(
      local.call("boom", "thenableFail", ctx, []),
      (err: SwarmError) =>
        err.code === "FAILED" &&
        err.message === "thenable boom" &&
        err.cause === thenableFailure,
    );
  });

  test("call applies the call timeout", async () => {
    const local = makeLocal();

    register(local, "slow", {
      wait: () => new Promise<void>((resolve) => setTimeout(resolve, 40)),
    });

    await assert.rejects(
      local.call("slow", "wait", ctx, [], 20),
      (err: SwarmError) => err.kind === "timeout",
    );
  });

  test("close emits down and rejects operations", () => {
    const local = makeLocal();
    const instance = register(local, "math", { add: () => 1 });
    const events: WatchEvent[] = [];

    local.watch((event) => events.push(event));
    local.close();

    assert.deepEqual(events, [
      { type: "up", instance },
      { type: "down", instance },
    ]);
    assert.deepEqual(local.registrations(), []);
    assert.equal(local.hasMethod("math", "add"), false);
    assert.throws(
      () => register(local, "echo", { ping: () => "pong" }),
      (err: SwarmError) => err.kind === "rejected",
    );
    assert.throws(
      () => local.unregister("math"),
      (err: SwarmError) => err.kind === "rejected",
    );
    assert.throws(
      () => local.call("math", "add", ctx, []),
      (err: SwarmError) => err.kind === "rejected",
    );
    assert.throws(
      () => local.subscribe("news", () => {}),
      (err: SwarmError) => err.kind === "rejected",
    );
    assert.throws(
      () => local.publish("news", 1, "node-a"),
      (err: SwarmError) => err.kind === "rejected",
    );
    assert.doesNotThrow(() => local.close());
  });

  test("drain blocks new registrations but still allows retracting", () => {
    const registry = new Registry(createEpoch());
    const local = new NodeLocal("node-a", createEpoch(), registry);
    const instance = register(local, "math", { add: () => 1 });
    const events: WatchEvent[] = [];

    registry.watch((event) => events.push(event));
    local.drain();

    assert.throws(
      () => register(local, "echo", { ping: () => "pong" }),
      (err: SwarmError) => err.code === "CLOSED",
    );
    assert.equal(local.hasMethod("echo", "ping"), false);
    assert.deepEqual(local.unregister("math"), instance);
    assert.deepEqual(events, [
      { type: "up", instance },
      { type: "down", instance },
    ]);
  });

  test("close forgets the local claims without repeating shared down events", () => {
    const registry = new Registry(createEpoch());
    const local = new NodeLocal("node-a", createEpoch(), registry);
    const instance = register(local, "math", { add: () => 1 });
    const events: WatchEvent[] = [];

    registry.watch((event) => events.push(event));
    local.close();

    assert.deepEqual(events, [
      { type: "up", instance },
      { type: "down", instance },
    ]);
    assert.deepEqual(registry.instances(), []);
  });

  test("publish delivers data and the sender", () => {
    const local = makeLocal();
    const received: Array<[unknown, string]> = [];

    const unsubscribe = local.subscribe("news", (data, from) =>
      received.push([data, from]),
    );

    local.publish("news", { ok: true }, "node-a");
    assert.deepEqual(received, [[{ ok: true }, "node-a"]]);

    unsubscribe();
    local.publish("news", { ok: false }, "node-a");
    assert.equal(received.length, 1);
  });

  test("a throwing subscriber crashes the process after delivery", () => {
    const script = `
import { NodeLocal } from "./nodelocal.ts";
import { Registry } from "./registry.ts";
import { createEpoch } from "./epoch.ts";

const local = new NodeLocal(
  "local-node",
  createEpoch(),
  new Registry(createEpoch()),
);

local.subscribe("news", () => {
  throw new Error("boom-local");
});
local.subscribe("news", () => console.log("delivered"));

local.publish("news", 1, "local-node");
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
    assert.match(result.stderr, /boom-local/);
    assert.match(result.stdout, /delivered/);
  });
});
