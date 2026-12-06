/*
 * timeout.test.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import { describe, test } from "node:test";
import { SwarmError } from "./errors.ts";
import { withTimeout } from "./timeout.ts";
import type { SettleReason } from "./timeout.ts";

const late = () => new SwarmError("timeout", "TIMEOUT", "late");
const never = () => new Promise<never>(() => {});

describe("withTimeout", () => {
  test("resolves before the deadline", async () => {
    const reasons: SettleReason[] = [];

    assert.equal(
      await withTimeout(
        7,
        { timeout: 50 },
        {
          timeoutError: late,
          onSettle: (reason) => {
            reasons.push(reason);
          },
        },
      ),
      7,
    );

    assert.equal(await withTimeout(Promise.resolve(7), { timeout: 50 }), 7);
    assert.deepEqual(reasons, ["value"]);
  });

  test("rejects with the value error", async () => {
    const failure = new Error("boom");

    await assert.rejects(
      withTimeout(Promise.reject(failure), { timeout: 50 }, { timeoutError: late }),
      (err: Error) => err === failure,
    );
  });

  test("rejects with the timeout error and removes the abort listener", async () => {
    const controller = new AbortController();
    const reasons: SettleReason[] = [];

    await assert.rejects(
      withTimeout(
        never(),
        { timeout: 20, signal: controller.signal },
        {
          timeoutError: late,
          onSettle: (reason) => {
            reasons.push(reason);
          },
        },
      ),
      (err: SwarmError) => err.kind === "timeout" && err.message === "late",
    );

    assert.deepEqual(reasons, ["timeout"]);
    assert.equal(getEventListeners(controller.signal, "abort").length, 0);
  });

  test("cancels on abort and settles once", async () => {
    const controller = new AbortController();
    const reasons: SettleReason[] = [];

    const pending = withTimeout(
      never(),
      { timeout: 1000, signal: controller.signal },
      {
        timeoutError: late,
        onSettle: (reason) => {
          reasons.push(reason);
        },
      },
    );

    assert.equal(getEventListeners(controller.signal, "abort").length, 1);

    controller.abort();
    controller.abort();

    await assert.rejects(
      pending,
      (err: SwarmError) => err.code === "CANCELLED",
    );

    assert.deepEqual(reasons, ["cancelled"]);
    assert.equal(getEventListeners(controller.signal, "abort").length, 0);
  });

  test("ignores an abort after the deadline", async () => {
    const controller = new AbortController();
    const reasons: SettleReason[] = [];

    await assert.rejects(
      withTimeout(
        never(),
        { timeout: 10, signal: controller.signal },
        {
          timeoutError: late,
          onSettle: (reason) => {
            reasons.push(reason);
          },
        },
      ),
      (err: SwarmError) => err.code === "TIMEOUT",
    );

    controller.abort();

    assert.deepEqual(reasons, ["timeout"]);
  });

  test("cancels when any of the signals aborts", async () => {
    const first = new AbortController();
    const second = new AbortController();

    const pending = withTimeout(never(), {
      signal: [first.signal, second.signal],
    });

    assert.equal(getEventListeners(first.signal, "abort").length, 1);
    assert.equal(getEventListeners(second.signal, "abort").length, 1);

    second.abort();

    await assert.rejects(
      pending,
      (err: SwarmError) => err.code === "CANCELLED",
    );

    assert.equal(getEventListeners(first.signal, "abort").length, 0);
    assert.equal(getEventListeners(second.signal, "abort").length, 0);
  });

  test("rejects without waiting when the signal already aborted", async () => {
    const controller = new AbortController();
    let settles = 0;

    controller.abort();

    await assert.rejects(
      withTimeout(never(), { signal: controller.signal, timeout: 50 }, {
        onSettle: () => {
          settles += 1;
        },
      }),
      (err: SwarmError) => err.code === "CANCELLED",
    );

    assert.equal(settles, 1);
    assert.equal(getEventListeners(controller.signal, "abort").length, 0);
  });

  test("rejects an invalid timeout", async () => {
    const reasons: SettleReason[] = [];

    await assert.rejects(
      withTimeout(
        never(),
        { timeout: 0 },
        {
          onSettle: (reason) => {
            reasons.push(reason);
          },
        },
      ),
      (err: SwarmError) => err.code === "INVALID_TIMEOUT",
    );

    assert.deepEqual(reasons, ["timeout"]);
  });
});
