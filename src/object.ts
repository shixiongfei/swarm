/*
 * object.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

export const hasOwn =
  Object.hasOwn ||
  ((obj: object, key: PropertyKey) =>
    Object.prototype.hasOwnProperty.call(obj, key));

export function isObject(value: unknown): value is object {
  return value !== null && typeof value === "object";
}

export function isThenable(value: unknown): value is PromiseLike<unknown> {
  return (
    (isObject(value) || typeof value === "function") &&
    typeof (value as { then?: unknown }).then === "function"
  );
}

export function isPlainObject(value: object) {
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function isList<T>(value: T | readonly T[]): value is readonly T[] {
  return Array.isArray(value);
}

export function toArray<T>(
  value: T | readonly T[] | undefined,
): readonly T[] {
  if (value === undefined) {
    return [];
  }

  return isList(value) ? value : [value];
}

export function readonly<T>(value: T): T {
  return readonlyValue(value, new WeakMap());
}

function readonlyValue<T>(value: T, cache: WeakMap<object, object>): T {
  if (!isObject(value)) {
    return value;
  }

  const cached = cache.get(value);

  if (cached !== undefined) {
    return cached as T;
  }

  if (value instanceof Date || value instanceof Uint8Array) {
    const copy =
      value instanceof Date ? new Date(value.getTime()) : new Uint8Array(value);

    cache.set(value, copy);

    return copy as T;
  }

  if (!Array.isArray(value) && !isPlainObject(value)) {
    return value;
  }

  const target =
    !Object.isExtensible(value) && Object.isFrozen(value)
      ? writableCopy(value)
      : value;

  const view = new Proxy(target, {
    get(target, key, receiver) {
      return readonlyValue(Reflect.get(target, key, receiver), cache);
    },
    set: readOnly,
    deleteProperty: readOnly,
    defineProperty: readOnly,
    setPrototypeOf: readOnly,
    preventExtensions: readOnly,
  });

  cache.set(value, view);

  return view as T;
}

function writableCopy(value: object) {
  if (Array.isArray(value)) {
    return value.slice();
  }

  const copy = { ...value };
  const proto = Object.getPrototypeOf(value);

  if (proto !== Object.prototype) {
    Object.setPrototypeOf(copy, proto);
  }

  return copy;
}

function readOnly(): never {
  throw new TypeError("object is not writable");
}

export function deepFreeze<T>(value: T, seen = new WeakSet<object>()): T {
  if (!isObject(value) || seen.has(value)) {
    return value;
  }

  if (!Array.isArray(value) && !isPlainObject(value)) {
    return value;
  }

  seen.add(value);

  for (const key of Object.keys(value)) {
    deepFreeze((value as Record<string, unknown>)[key], seen);
  }

  return Object.freeze(value);
}
