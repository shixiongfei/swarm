/*
 * guard.test.ts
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
import { guard } from "./guard.ts";
import { SwarmError } from "./errors.ts";
import { Node } from "./node.ts";
import { freePort, serve } from "./testutil.ts";
import type { CallContext } from "./nodelocal.ts";

const ctx: CallContext = {
  from: "node-a",
  service: "wallet",
  method: "charge",
  signal: new AbortController().signal,
};

const isForbidden = (error: unknown) =>
  error instanceof SwarmError && error.code === "FORBIDDEN";

describe("guard", () => {
  test("runs the handler with the full arguments when the check passes", () => {
    const seen: unknown[] = [];

    const charge = guard((_ctx: CallContext, userId: string) => {
      seen.push(userId);

      return true;
    })((_ctx: CallContext, _userId: string, amount: number) => amount * 2);

    assert.equal(charge(ctx, "u1", 10), 20);
    assert.deepEqual(seen, ["u1"]);
  });

  test("sees the trailing arguments the handler declares", () => {
    const seen: unknown[][] = [];

    const charge = guard(
      (_ctx: CallContext, userId: string, ...rest: unknown[]) => {
        seen.push([userId, ...rest]);

        return true;
      },
    )((_ctx: CallContext, _userId: string, _amount: number, _currency: string) => 0);

    charge(ctx, "u1", 10, "cny");

    assert.deepEqual(seen, [["u1", 10, "cny"]]);
  });

  test("rejects with FORBIDDEN and skips the handler when the check is false", () => {
    let calls = 0;

    const charge = guard((_ctx: CallContext, _userId: string) => false)(
      (_ctx: CallContext, _userId: string, _amount: number) => {
        calls += 1;

        return 0;
      },
    );

    assert.throws(() => charge(ctx, "u1", 10), isForbidden);
    assert.equal(calls, 0);
  });

  test("maps the error thrown by the check", () => {
    const denied = new SwarmError("failed", "FAILED", "policy denied", false);

    const passThrough = guard(() => {
      throw denied;
    })((_ctx: CallContext) => 0);

    assert.throws(() => passThrough(ctx), (error) => error === denied);

    const mapped = guard(() => {
      throw new Error("user is banned");
    })((_ctx: CallContext) => 0);

    assert.throws(
      () => mapped(ctx),
      (error: SwarmError) =>
        error.code === "FORBIDDEN" && error.message === "user is banned",
    );
  });

  test("passes through the error thrown by the handler", () => {
    const boom = new SwarmError("failed", "FAILED", "boom", false);

    const charge = guard((_ctx: CallContext) => true)((_ctx: CallContext) => {
      throw boom;
    });

    assert.throws(() => charge(ctx), (error) => error === boom);
  });

  test("composes guards from the outside in", () => {
    const order: string[] = [];

    const outer = guard((_ctx: CallContext, _userId: string) => {
      order.push("outer");

      return true;
    });

    const inner = guard((_ctx: CallContext, _userId: string) => {
      order.push("inner");

      return true;
    });

    const charge = outer(
      inner((_ctx: CallContext, _userId: string, _amount: number) => {
        order.push("handler");

        return 0;
      }),
    );

    charge(ctx, "u1", 10);

    assert.deepEqual(order, ["outer", "inner", "handler"]);
  });

  test("stops at the first rejecting guard", () => {
    const order: string[] = [];

    const outer = guard((_ctx: CallContext, _userId: string) => false);
    const inner = guard((_ctx: CallContext, _userId: string) => {
      order.push("inner");

      return true;
    });

    const charge = outer(
      inner((_ctx: CallContext, _userId: string) => {
        order.push("handler");

        return 0;
      }),
    );

    assert.throws(() => charge(ctx, "u1"), isForbidden);
    assert.deepEqual(order, []);
  });

  test("supports the immediate form", () => {
    const charge = guard(
      (_ctx: CallContext, _userId: string) => true,
      (_ctx: CallContext, _userId: string, amount: number) => amount,
    );

    assert.equal(charge(ctx, "u1", 7), 7);
  });

  test("reports the reason returned by the check", () => {
    const charge = guard((_ctx: CallContext, userId: string) =>
      userId === "banned" ? "user is banned" : true,
    )((_ctx: CallContext, _userId: string) => 0);

    assert.throws(
      () => charge(ctx, "banned"),
      (error: SwarmError) =>
        error.code === "FORBIDDEN" && error.message === "user is banned",
    );

    assert.equal(charge(ctx, "u1"), 0);
  });

  test("delivers the reason to the caller across nodes", async (t) => {
    const a = new Node({ secret: "test", cluster: "guard-remote" });
    const b = new Node({ secret: "test", cluster: "guard-remote" });
    const addr = `tcp://127.0.0.1:${await freePort()}`;

    await a.listen({ url: addr });
    await b.connect({ url: addr });

    t.after(() => {
      a.close();
      b.close();
    });

    serve(a, "wallet", {
      charge: guard(
        (_ctx: CallContext, _userId: string) => "quota exhausted",
        (_ctx: CallContext, _userId: string, _amount: number) => 0,
      ),
      inspect: (ctx: CallContext) => ({
        from: ctx.from,
        service: ctx.service,
        method: ctx.method,
      }),
    });

    await b.waitFor("wallet");

    assert.deepEqual(await b.call("wallet", "inspect"), {
      from: b.nodeId,
      service: "wallet",
      method: "inspect",
    });
    assert.deepEqual(await a.call("wallet", "inspect"), {
      from: a.nodeId,
      service: "wallet",
      method: "inspect",
    });

    await assert.rejects(
      b.call("wallet", "charge", ["u1", 10]),
      (error: SwarmError) =>
        error.code === "FORBIDDEN" && error.message === "quota exhausted",
    );
  });

  test("keeps the promise returned by the handler", async () => {
    const charge = guard((_ctx: CallContext, _userId: string) => true)(
      async (_ctx: CallContext, _userId: string, amount: number) => amount,
    );

    assert.equal(await charge(ctx, "u1", 3), 3);
  });
});
