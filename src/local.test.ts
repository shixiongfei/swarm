/*
 * local.test.ts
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
import { Local } from "./local.ts";
import { createEpoch } from "./epoch.ts";
import type { CallContext } from "./local.ts";
import type { SwarmError } from "./errors.ts";

const ctx: CallContext = {
  from: "node-a",
  signal: new AbortController().signal,
};

function makeLocal() {
  return new Local({ epoch: createEpoch() });
}

describe("Local", () => {
  test("register makes the service available", () => {
    const local = makeLocal();

    local.register("math", { add: (_ctx, a: number, b: number) => a + b });

    assert.equal(local.has("math"), true);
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

    local.register("math", previous);
    local.register("math", { add: () => 1 });

    assert.equal(local.invoke("math", "add", ctx, []), 1);

    local.register("math", previous);

    assert.equal(disposed, 0);
    assert.equal(local.invoke("math", "add", ctx, []), 0);
  });

  test("unregister removes only the named service", () => {
    const local = makeLocal();

    local.register("math", { add: () => 1 });
    local.register("echo", { one: (value: unknown) => value });

    local.unregister("math");

    assert.equal(local.has("math"), false);
    assert.equal(local.has("echo"), true);
  });

  test("unregister unknown services does nothing", () => {
    const local = makeLocal();

    assert.doesNotThrow(() => local.unregister("nope"));
  });

  test("invoke runs the handler with the given arguments", async () => {
    const local = makeLocal();
    let received: unknown[] | undefined;
    let from: string | undefined;

    local.register("echo", {
      count: (context, ...args: unknown[]) => {
        received = args;
        from = context.from;
        return args.length;
      },
    });

    assert.equal(await local.invoke("echo", "count", ctx, [1, 2]), 2);
    assert.deepEqual(received, [1, 2]);
    assert.equal(from, "node-a");
  });

  test("invoke awaits an async handler", async () => {
    const local = makeLocal();
    local.register("math", { add: async (_ctx, a: number, b: number) => a + b });

    assert.equal(await local.invoke("math", "add", ctx, [2, 3]), 5);
  });

  test("invoke rejects unknown services and methods", () => {
    const local = makeLocal();
    local.register("math", { add: () => 0 });

    assert.throws(
      () => local.invoke("nope", "add", ctx, []),
      (err: SwarmError) => err.kind === "not-found",
    );
    assert.throws(
      () => local.invoke("math", "nope", ctx, []),
      (err: SwarmError) => err.kind === "not-found",
    );
  });

  test("invoke ignores inherited properties", () => {
    const local = makeLocal();
    local.register("math", { add: () => 0 });

    assert.throws(
      () => local.invoke("math", "toString", ctx, []),
      (err: SwarmError) => err.kind === "not-found",
    );
  });

  test("invoke maps a handler exception", async () => {
    const local = makeLocal();
    const syncFailure = new Error("sync boom");
    const asyncFailure = new Error("async boom");
    const thenableFailure = new Error("thenable boom");

    local.register("boom", {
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
      () => local.invoke("boom", "syncFail", ctx, []),
      (err: SwarmError) =>
        err.code === "FAILED" &&
        err.message === "sync boom" &&
        err.cause === syncFailure,
    );

    await assert.rejects(
      local.invoke("boom", "asyncFail", ctx, []),
      (err: SwarmError) =>
        err.code === "FAILED" &&
        err.message === "async boom" &&
        err.cause === asyncFailure,
    );

    await assert.rejects(
      local.invoke("boom", "thenableFail", ctx, []),
      (err: SwarmError) =>
        err.code === "FAILED" &&
        err.message === "thenable boom" &&
        err.cause === thenableFailure,
    );
  });

  test("invoke applies the call timeout", async () => {
    const local = makeLocal();

    local.register("slow", {
      wait: () => new Promise<void>((resolve) => setTimeout(resolve, 40)),
    });

    await assert.rejects(
      local.invoke("slow", "wait", ctx, [], 20),
      (err: SwarmError) => err.kind === "timeout",
    );
  });

  test("operations fail after close", () => {
    const local = makeLocal();

    local.register("math", { add: () => 0 });
    local.close();

    assert.equal(local.has("math"), false);
    assert.throws(
      () => local.register("math", {}),
      (err: SwarmError) => err.kind === "rejected",
    );
    assert.throws(
      () => local.unregister("math"),
      (err: SwarmError) => err.kind === "rejected",
    );
    assert.throws(
      () => local.invoke("math", "add", ctx, []),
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
import { Local } from "./local.ts";
import { createEpoch } from "./epoch.ts";

const local = new Local({ epoch: createEpoch() });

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
