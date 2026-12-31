/*
 * once.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

export function once<A extends unknown[], R>(
  fn: (...args: A) => R,
): (...args: A) => R {
  let called = false;
  let result: R;
  let threw = false;
  let thrownValue: unknown;

  return function (this: unknown, ...args: A) {
    if (called) {
      if (threw) throw thrownValue;
      return result;
    }

    called = true;
    try {
      result = fn.apply(this, args);
    } catch (error) {
      threw = true;
      thrownValue = error;
      throw error;
    }

    return result;
  };
}
