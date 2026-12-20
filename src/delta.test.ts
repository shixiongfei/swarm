/*
 * delta.test.ts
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
import { applyDelta, diffState, isDelta } from "./delta.ts";
import { isObject, isPlainObject } from "./object.ts";
import type { Delta } from "./delta.ts";

const frame = (ops: Delta["ops"]): Delta => ({ version: 1, since: 0, ops });

describe("delta helpers", () => {
  test("isDelta accepts only framed operation lists", () => {
    assert.equal(isDelta({ version: 1, since: 0, ops: [] }), true);
    assert.equal(isDelta({ version: 1, since: 0, ops: {} }), false);
    assert.equal(isDelta({ version: 1, ops: [] }), false);
    assert.equal(isDelta({ version: "1", since: 0, ops: [] }), false);
    assert.equal(isDelta([1, 0, []]), false);
    assert.equal(isDelta(null), false);
  });

  test("diffState emits nothing for a state compared to itself", () => {
    const state = { count: 0, items: [{ id: "a" }], at: new Date(1) };

    assert.deepEqual(diffState(state, state), []);
    assert.deepEqual(diffState(state, { ...state }), []);
  });

  test("a delta round-trips a state of mixed shapes", () => {
    const pairs: Array<[unknown, unknown]> = [
      [1, 2],
      ["a", "ab"],
      [null, { k: 1 }],
      [{ k: 1 }, null],
      [[], []],
      [{ a: 1 }, { a: 1, b: 2 }],
      [{ a: 1, b: 2 }, { a: 1 }],
      [
        { list: [1, 2, 3], at: new Date(5) },
        { list: [1, 9, 3, 4], at: new Date(6) },
      ],
      [
        { nested: { deep: { value: "x" } } },
        { nested: { deep: { value: "y" } } },
      ],
    ];

    for (const [before, after] of pairs) {
      const ops = diffState(before, after);

      assert.deepEqual(
        applyDelta(before, frame(ops)),
        after,
        `round trip failed for ${JSON.stringify(before)}`,
      );
    }
  });

  test("a delta keeps the references of untouched subtrees", () => {
    const base = { a: { x: 1, y: 2 }, b: { z: 3 } };
    const result = applyDelta(
      base,
      frame(diffState(base, { ...base, a: { x: 9, y: 2 } })),
    );

    assert.notEqual(result, base);
    assert.notEqual((result as typeof base).a, base.a);
    assert.equal((result as typeof base).b, base.b);
    assert.deepEqual(result, { a: { x: 9, y: 2 }, b: { z: 3 } });
  });

  test("applying a delta leaves the input state untouched", () => {
    const base = { hp: 100, team: { id: "red" }, tags: ["a"] };
    const before = structuredClone(base);

    const result = applyDelta(
      base,
      frame([
        ["set", ["hp"], 1],
        ["set", ["team", "id"], "blue"],
        ["push", ["tags"], ["b"]],
      ]),
    );

    assert.deepEqual(result, { hp: 1, team: { id: "blue" }, tags: ["a", "b"] });
    assert.deepEqual(base, before);

    const list = [1, 2];

    assert.deepEqual(applyDelta(list, frame([["push", [], [3]]])), [1, 2, 3]);
    assert.deepEqual(applyDelta(list, frame([["cut", [], 1]])), [1]);
    assert.deepEqual(list, [1, 2]);

    const broken = { hp: 100, team: { id: "red" } };
    const brokenBefore = structuredClone(broken);

    assert.equal(
      applyDelta(
        broken,
        frame([
          ["set", ["hp"], 1],
          ["set", ["missing", "id"], "blue"],
        ]),
      ),
      undefined,
    );
    assert.deepEqual(broken, brokenBefore);
  });

  test("a delta replaces the whole state at an empty path", () => {
    assert.equal(applyDelta(1, frame([["set", [], 2]])), 2);
    assert.deepEqual(applyDelta({ a: 1 }, frame([["set", [], { b: 2 }]])), {
      b: 2,
    });
    assert.deepEqual(applyDelta([1], frame([["push", [], [2]]])), [1, 2]);
    assert.deepEqual(applyDelta([1, 2], frame([["cut", [], 1]])), [1]);
  });

  test("a delta refuses operations it cannot apply", () => {
    const base = { count: 1, list: [1] };

    assert.equal(
      applyDelta(base, frame([["set", ["count", "deep"], 1]])),
      undefined,
    );
    assert.equal(
      applyDelta(base, frame([["push", ["count"], [1]]])),
      undefined,
    );
    assert.equal(applyDelta(base, frame([["cut", ["count"], 0]])), undefined);
    assert.equal(
      applyDelta(base, frame([["bogus", ["count"], 1] as never])),
      undefined,
    );
    assert.equal(
      applyDelta(base, frame([["set", "count" as never, 1]])),
      undefined,
    );
    assert.equal(applyDelta(1, frame([["set", ["a"], 1]])), undefined);
  });

  test("a delta creates a key that the state does not have yet", () => {
    const base = { count: 1 };

    assert.deepEqual(applyDelta(base, frame([["set", ["added"], 2]])), {
      count: 1,
      added: 2,
    });
    assert.deepEqual(base, { count: 1 });
  });

  test("a delta over a long array collapses into one replacement", () => {
    for (const length of [100, 2000]) {
      const before = Array.from({ length }, (_, index) => index);
      const after = before.map((value) => value + 1);
      const ops = diffState(before, after);

      assert.equal(ops.length, 1, `length ${length}`);
      assert.deepEqual(ops[0], ["set", [], after]);
      assert.deepEqual(applyDelta(before, frame(ops)), after);
    }
  });

  test("a delta over a long array appends without copying the whole array", () => {
    const before = Array.from({ length: 100 }, (_, index) => ({ id: index }));
    const after = [...before, { id: 100 }];
    const ops = diffState(before, after);

    assert.deepEqual(ops, [["push", [], [{ id: 100 }]]]);
    assert.deepEqual(applyDelta(before, frame(ops)), after);
  });

  test("a delta over a long object collapses only when keys change", () => {
    const before = Object.fromEntries(
      Array.from({ length: 40 }, (_, index) => [`k${index}`, index]),
    );
    const changed = Object.fromEntries(
      Object.entries(before).map(([key, value]) => [key, value + 1]),
    );
    const trimmed = Object.fromEntries(Object.entries(before).slice(0, 5));
    const extended = Object.fromEntries(
      Array.from({ length: 200 }, (_, index) => [`n${index}`, index]),
    );

    assert.equal(diffState(before, changed).length, 40);
    assert.deepEqual(diffState(before, trimmed), [["set", [], trimmed]]);
    assert.deepEqual(
      applyDelta(before, frame(diffState(before, changed))),
      changed,
    );

    const grown = { ...trimmed, ...extended };
    assert.deepEqual(diffState(before, grown), [["set", [], grown]]);
    assert.deepEqual(
      applyDelta(before, frame(diffState(before, grown))),
      grown,
    );
  });

  test("a delta round-trips randomly mutated states", () => {
    const random = (seed: number) => {
      let state = seed >>> 0;

      return () => {
        state = (state * 1664525 + 1013904223) >>> 0;
        return state / 4294967296;
      };
    };

    const makeValue = (rnd: () => number, depth: number): unknown => {
      const pick = rnd();

      if (depth <= 0 || pick < 0.35) {
        const leaf = rnd();

        if (leaf < 0.4) return Math.floor(rnd() * 1000);
        if (leaf < 0.6) return `s${Math.floor(rnd() * 100)}`;
        if (leaf < 0.75) return rnd() < 0.5;
        if (leaf < 0.85) return null;
        return new Date(Math.floor(rnd() * 1e12));
      }

      if (pick < 0.65) {
        return Array.from({ length: Math.floor(rnd() * 6) }, () =>
          makeValue(rnd, depth - 1),
        );
      }

      const value: Record<string, unknown> = {};

      for (let index = 0; index < Math.floor(rnd() * 5); index++) {
        value[`k${index}`] = makeValue(rnd, depth - 1);
      }

      return value;
    };

    const mutate = (
      rnd: () => number,
      value: unknown,
      depth: number,
    ): unknown => {
      if (rnd() < 0.25) {
        return makeValue(rnd, depth);
      }

      if (Array.isArray(value)) {
        const next = value.map((entry) => mutate(rnd, entry, depth - 1));
        const pick = rnd();

        if (pick < 0.3) next.push(makeValue(rnd, depth - 1));
        else if (pick < 0.5 && next.length > 0) next.pop();

        return next;
      }

      if (value instanceof Date) {
        return new Date(value.getTime() + Math.floor(rnd() * 1000));
      }

      if (isObject(value) && isPlainObject(value)) {
        const next: Record<string, unknown> = {};

        for (const [key, entry] of Object.entries(value)) {
          if (rnd() < 0.15) continue;
          next[key] = mutate(rnd, entry, depth - 1);
        }

        if (rnd() < 0.15) {
          next[`n${Math.floor(rnd() * 10)}`] = makeValue(rnd, depth - 1);
        }

        return next;
      }

      return value;
    };

    const rnd = random(20261206);

    for (let round = 0; round < 300; round++) {
      const base = makeValue(rnd, 4);
      const frozen = structuredClone(base);
      const next = mutate(rnd, base, 4);
      const delta = frame(diffState(base, next));

      assert.deepEqual(
        applyDelta(base, delta),
        next,
        `round ${round} diverged`,
      );
      assert.deepEqual(base, frozen, `round ${round} mutated its input`);
    }
  });
});
