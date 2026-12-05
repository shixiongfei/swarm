/*
 * errors.test.ts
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
import { isRetriable, SwarmError } from "./errors.ts";

describe("isRetriable", () => {
  test("only reports failures that never reached the handler", () => {
    const congested = new SwarmError("failed", "CONGESTED", "busy", true);
    const timeout = new SwarmError("timeout", "TIMEOUT", "timed out");

    assert.equal(isRetriable(congested), true);
    assert.equal(isRetriable(timeout), false);
    assert.equal(isRetriable(new Error("boom")), false);
    assert.equal(isRetriable(undefined), false);
  });
});
