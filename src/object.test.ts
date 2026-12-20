/*
 * object.test.ts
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
import { hasOwn, isObject, isPlainObject, toArray } from "./object.ts";

describe("object helpers", () => {
  test("hasOwn ignores inherited properties", () => {
    const value = Object.assign(Object.create({ inherited: 1 }), { own: 2 });

    assert.equal(hasOwn(value, "own"), true);
    assert.equal(hasOwn(value, "inherited"), false);
    assert.equal(hasOwn(value, "toString"), false);
  });

  test("toArray normalizes a single value, a list, and nothing", () => {
    const list = [1, 2];

    assert.deepEqual(toArray(undefined), []);
    assert.deepEqual(toArray(1), [1]);
    assert.equal(toArray(list), list);
  });

  test("isPlainObject tells plain objects from everything else", () => {
    class Point {
      x = 1;
    }

    assert.equal(isPlainObject({}), true);
    assert.equal(isPlainObject(Object.create(null)), true);
    assert.equal(isPlainObject(new Point()), false);
    assert.equal(isPlainObject([]), false);
    assert.equal(isPlainObject(new Date()), false);
    assert.equal(isObject(null), false);
    assert.equal(
      isObject(() => 0),
      false,
    );
    assert.equal(isObject({}), true);
  });
});
