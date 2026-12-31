/*
 * once.test.ts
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
import { once } from "./once.ts";

describe("once", () => {
  test("runs the function once and returns the first result", () => {
    let calls = 0;
    const init = once((value: number) => {
      calls += 1;

      return value * 2;
    });

    assert.equal(init(2), 4);
    assert.equal(init(5), 4);
    assert.equal(calls, 1);
  });

  test("rethrows a cached error without running the function again", () => {
    let calls = 0;
    const boom = new Error("boom");
    const init = once(() => {
      calls += 1;

      throw boom;
    });

    assert.throws(() => init(), (err: unknown) => err === boom);
    assert.throws(() => init(), (err: unknown) => err === boom);
    assert.equal(calls, 1);
  });
});
