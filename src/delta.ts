/*
 * delta.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { isObject, isPlainObject } from "./object.ts";

export type StatePath = Array<string | number>;

export type StateOp =
  | ["set", StatePath, unknown]
  | ["del", StatePath]
  | ["push", StatePath, unknown[]]
  | ["cut", StatePath, number];

export type Delta = {
  version: number;
  since: number;
  ops: StateOp[];
};

const replaceThreshold = 32;

export function isDelta(value: unknown): value is Delta {
  if (!isObject(value)) {
    return false;
  }

  const delta = value as Partial<Delta>;

  return (
    Number.isInteger(delta.version) &&
    Number.isInteger(delta.since) &&
    Array.isArray(delta.ops)
  );
}

export function diffState(previous: unknown, next: unknown): StateOp[] {
  const ops: StateOp[] = [];

  compare(previous, next, [], ops);

  return ops;
}

function compare(
  previous: unknown,
  next: unknown,
  path: StatePath,
  ops: StateOp[],
) {
  if (Object.is(previous, next)) {
    return;
  }

  if (Array.isArray(previous) && Array.isArray(next)) {
    compareArray(previous, next, path, ops);
    return;
  }

  if (
    isObject(previous) &&
    isObject(next) &&
    isPlainObject(previous) &&
    isPlainObject(next)
  ) {
    compareObject(
      previous as Record<string, unknown>,
      next as Record<string, unknown>,
      path,
      ops,
    );
    return;
  }

  ops.push(["set", path.slice(), next]);
}

function compareObject(
  previous: Record<string, unknown>,
  next: Record<string, unknown>,
  path: StatePath,
  ops: StateOp[],
) {
  const start = ops.length;
  const keys = Object.keys(previous);
  let direct = 0;

  for (const key of keys) {
    if (!Object.hasOwn(next, key)) {
      ops.push(["del", [...path, key]]);
      direct += 1;

      if (direct > replaceThreshold && direct * 2 > keys.length) {
        ops.length = start;
        ops.push(["set", path.slice(), next]);
        return;
      }

      continue;
    }

    const before = previous[key];
    const after = next[key];

    if (Object.is(before, after)) {
      continue;
    }

    path.push(key);
    compare(before, after, path, ops);
    path.pop();
  }

  for (const key of Object.keys(next)) {
    if (!Object.hasOwn(previous, key)) {
      ops.push(["set", [...path, key], next[key]]);
      direct += 1;

      if (direct > replaceThreshold && direct * 2 > keys.length) {
        ops.length = start;
        ops.push(["set", path.slice(), next]);
        return;
      }
    }
  }

  if (direct > replaceThreshold && direct * 2 > keys.length) {
    ops.length = start;
    ops.push(["set", path.slice(), next]);
  }
}

function compareArray(
  previous: unknown[],
  next: unknown[],
  path: StatePath,
  ops: StateOp[],
) {
  const start = ops.length;
  const shared = Math.min(previous.length, next.length);

  for (let index = 0; index < shared; index++) {
    const before = previous[index];
    const after = next[index];

    if (Object.is(before, after)) {
      continue;
    }

    path.push(index);
    compare(before, after, path, ops);
    path.pop();

    const changed = ops.length - start;

    if (changed > replaceThreshold && changed * 2 > shared) {
      ops.length = start;
      ops.push(["set", path.slice(), next]);
      return;
    }
  }

  if (next.length > previous.length) {
    ops.push(["push", path.slice(), next.slice(shared)]);
  } else if (next.length < previous.length) {
    ops.push(["cut", path.slice(), next.length]);
  }

  const changed = ops.length - start;

  if (changed > replaceThreshold && changed * 2 > shared) {
    ops.length = start;
    ops.push(["set", path.slice(), next]);
  }
}

export function applyDelta<T>(state: T, delta: Delta): T | undefined {
  const copies = new Map<object, object>();
  let root: unknown = state;
  let copied = false;

  for (const op of delta.ops) {
    if (!Array.isArray(op) || !Array.isArray(op[1])) {
      return undefined;
    }

    const [operator, path, value] = op;

    if (path.length === 0 && operator === "set") {
      return value as T;
    }

    if (!copied) {
      if (!isObject(root)) {
        return undefined;
      }

      const copy = shallow(root, copies);

      if (copy === undefined) {
        return undefined;
      }

      root = copy;
      copied = true;
    }

    if (path.length === 0) {
      if (!Array.isArray(root)) {
        return undefined;
      }

      if (operator === "push" && Array.isArray(value)) {
        for (const entry of value) {
          root.push(entry);
        }
        continue;
      }

      if (operator === "cut" && typeof value === "number") {
        root.length = value;
        continue;
      }

      return undefined;
    }

    if (operator === "push" || operator === "cut") {
      const target = descend(root, path, copies);

      if (!Array.isArray(target)) {
        return undefined;
      }

      if (operator === "push" && Array.isArray(value)) {
        for (const entry of value) {
          target.push(entry);
        }
        continue;
      }

      if (operator === "cut" && typeof value === "number") {
        target.length = value;
        continue;
      }

      return undefined;
    }

    const key = path[path.length - 1];
    const parent = descend(root, path.slice(0, -1), copies);

    if (parent === undefined) {
      return undefined;
    }

    const record = parent as Record<string | number, unknown>;

    if (operator === "set") {
      record[key] = value;
      continue;
    }

    if (operator === "del") {
      delete record[key];
      continue;
    }

    return undefined;
  }

  return root as T;
}

function descend(
  root: unknown,
  path: StatePath,
  copies: Map<object, object>,
): object | undefined {
  let node: unknown = root;

  for (const key of path) {
    if (!isObject(node)) {
      return undefined;
    }

    const record = node as Record<string | number, unknown>;
    const child = record[key];

    if (!isObject(child)) {
      return undefined;
    }

    let copy = copies.get(child);

    if (copy === undefined) {
      copy = shallow(child, copies);

      if (copy === undefined) {
        return undefined;
      }
    }

    record[key] = copy;
    node = copy;
  }

  return isObject(node) ? node : undefined;
}

function shallow(
  value: object,
  copies: Map<object, object>,
): object | undefined {
  let copy: object;

  if (Array.isArray(value)) {
    copy = value.slice();
  } else if (isPlainObject(value)) {
    copy = { ...value };

    const proto = Object.getPrototypeOf(value);

    if (proto !== Object.prototype) {
      Object.setPrototypeOf(copy, proto);
    }
  } else {
    return undefined;
  }

  copies.set(value, copy);

  return copy;
}
