/*
 * serial.test.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { Node } from "./node.ts";
import { serial } from "./serial.ts";
import { serve } from "./testutil.ts";
import { SwarmError } from "./errors.ts";
import type { CallContext, Methods } from "./nodelocal.ts";

describe("serial", () => {
  test("runs the calls of one service one at a time in arrival order", async (t) => {
    const node = new Node({ secret: "test", cluster: "serial-order" });
    const order: string[] = [];

    t.after(() => node.close());

    serve(node, 
      "svc",
      serial({
        hit: async (_ctx, n: number) => {
          order.push(`start${n}`);

          await new Promise((resolve) =>
            setTimeout(resolve, n === 1 ? 30 : 0),
          );

          order.push(`end${n}`);

          return n;
        },
      }),
    );

    const [one, two] = await Promise.all([
      node.call("svc", "hit", [1]),
      node.call("svc", "hit", [2]),
    ]);

    assert.deepEqual(order, ["start1", "end1", "start2", "end2"]);
    assert.equal(one, 1);
    assert.equal(two, 2);
  });

  test("does not run a queued call after the methods are disposed", async () => {
    let ran = 0;
    const svc: Methods = serial({
      slow: () => new Promise((resolve) => setTimeout(() => resolve("slow"), 20)),
      next: () => {
        ran += 1;

        return "next";
      },
    });
    const ctx = (controller: AbortController) => ({
      from: "peer-node",
      service: "svc",
      method: "slow",
      signal: controller.signal,
    });

    const slow = svc.slow(ctx(new AbortController()));
    const queued = svc.next(ctx(new AbortController()));

    await new Promise((resolve) => setTimeout(resolve, 5));

    svc[Symbol.dispose]?.();

    await assert.rejects(queued, (err: SwarmError) => err.code === "CLOSED");
    assert.equal(await slow, "slow");
    assert.equal(ran, 0);
  });

  test("rejects a cancelled call before the running call settles", async () => {
    const svc = serial({
      slow: async (_ctx: CallContext) =>
        new Promise((resolve) => setTimeout(resolve, 20)),
      next: async (_ctx: CallContext) => "next",
    });
    const ctx = (controller: AbortController) => ({
      from: "peer-node",
      service: "svc",
      method: "slow",
      signal: controller.signal,
    });
    const timedOut = new AbortController();
    const plain = new AbortController();
    const reason = new SwarmError("timeout", "TIMEOUT", "call timed out");

    const first = svc.slow(ctx(new AbortController()));
    const second = svc.next(ctx(timedOut));
    const third = svc.next(ctx(plain));
    let firstDone = false;

    void first.then(() => {
      firstDone = true;
    });

    timedOut.abort(reason);
    plain.abort(new Error("no reason"));

    await assert.rejects(second, (err: unknown) => err === reason);
    await assert.rejects(third, (err: SwarmError) => err.code === "CANCELLED");
    assert.equal(firstDone, false);

    await first;
  });

  test("runs the dispose hook of the wrapped methods", () => {
    let disposed = 0;

    const methods = serial({
      ping: () => "pong",
      [Symbol.dispose]: () => {
        disposed += 1;
      },
    });

    methods[Symbol.dispose]?.();

    assert.equal(disposed, 1);
  });
});
