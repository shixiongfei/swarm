/*
 * store.test.ts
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
import { createStore, isSnapshot, snapshotReply } from "./store.ts";

describe("store helpers", () => {
  test("isSnapshot accepts only versioned frames", () => {
    assert.equal(isSnapshot({ version: 1, value: undefined }), true);
    assert.equal(isSnapshot({ version: 1, value: 0 }), true);
    assert.equal(isSnapshot({ version: 1 }), false);
    assert.equal(isSnapshot({ version: 1.5, value: 0 }), false);
    assert.equal(isSnapshot({ since: 0, ops: [] }), false);
    assert.equal(isSnapshot("snapshot"), false);
  });

  test("a snapshot replaces the baseline and older frames are stale", () => {
    const store = createStore<{ hp: number }>();

    assert.equal(store.apply({ version: 5, value: { hp: 1 } }), "applied");
    assert.deepEqual(store.raw, { hp: 1 });
    assert.equal(store.version, 5);

    assert.equal(store.apply({ version: 5, value: { hp: 2 } }), "stale");
    assert.equal(store.apply({ version: 4, value: { hp: 3 } }), "stale");
    assert.equal(store.apply({ nonsense: true }), "stale");
    assert.deepEqual(store.raw, { hp: 1 });
    assert.equal(store.version, 5);
  });

  test("a delta continues from the stored version", () => {
    const store = createStore<{ hp: number; tags: string[] }>();

    store.apply({ version: 5, value: { hp: 100, tags: ["a"] } });
    assert.equal(store.takeOps(), undefined);

    assert.equal(
      store.apply({
        version: 6,
        since: 5,
        ops: [
          ["set", ["hp"], 90],
          ["push", ["tags"], ["b"]],
        ],
      }),
      "applied",
    );
    assert.deepEqual(store.raw, { hp: 90, tags: ["a", "b"] });
    assert.equal(store.version, 6);
    assert.deepEqual(store.takeOps(), [
      ["set", ["hp"], 90],
      ["push", ["tags"], ["b"]],
    ]);
    assert.equal(store.takeOps(), undefined);

    assert.equal(
      store.apply({ version: 6, since: 5, ops: [["set", ["hp"], 1]] }),
      "stale",
    );
    assert.equal(store.takeOps(), undefined);
    assert.equal(
      store.apply({ version: 7, since: 6, ops: [["set", ["hp"], 80]] }),
      "applied",
    );
    assert.deepEqual(store.raw, { hp: 80, tags: ["a", "b"] });
  });

  test("a delta that cannot continue is a gap and clears the baseline", () => {
    const missing = createStore<{ hp: number }>();

    assert.equal(
      missing.apply({ version: 1, since: 0, ops: [["set", ["hp"], 1]] }),
      "gap",
    );
    assert.equal(missing.raw, undefined);
    assert.equal(missing.version, Number.NEGATIVE_INFINITY);

    const drifted = createStore<{ hp: number }>();

    drifted.apply({ version: 5, value: { hp: 100 } });

    assert.equal(
      drifted.apply({ version: 7, since: 6, ops: [["set", ["hp"], 1]] }),
      "gap",
    );
    assert.equal(drifted.raw, undefined);

    const broken = createStore<{ hp: number }>();

    broken.apply({ version: 5, value: { hp: 100 } });

    assert.equal(
      broken.apply({ version: 6, since: 5, ops: [["set", ["hp", "deep"], 1]] }),
      "gap",
    );
    assert.equal(broken.raw, undefined);

    assert.equal(broken.apply({ version: 7, value: { hp: 70 } }), "applied");
    assert.deepEqual(broken.raw, { hp: 70 });
  });

  test("reset forgets the baseline", () => {
    const store = createStore<{ hp: number }>();

    store.apply({ version: 5, value: { hp: 100 } });
    store.reset();

    assert.equal(store.raw, undefined);
    assert.equal(store.version, Number.NEGATIVE_INFINITY);
    assert.equal(
      store.apply({ version: 6, since: 5, ops: [["set", ["hp"], 1]] }),
      "gap",
    );
  });

  test("replies with the smallest frame the caller can apply", () => {
    const store = createStore<{ hp: number; tags: string[] }>();
    const current = { hp: 90, tags: [] };
    const cached = { hp: 100, tags: [] };
    const base = () =>
      store.raw === undefined
        ? undefined
        : { version: store.version, value: store.raw };

    assert.deepEqual(
      snapshotReply(base(), { version: 5, value: current }, null),
      {
        version: 5,
        value: current,
      },
    );

    store.apply({ version: 5, value: cached });

    assert.equal(
      snapshotReply(base(), { version: 5, value: current }, 5),
      null,
    );

    assert.deepEqual(snapshotReply(base(), { version: 6, value: current }, 5), {
      version: 6,
      since: 5,
      ops: [["set", ["hp"], 90]],
    });

    assert.deepEqual(snapshotReply(base(), { version: 6, value: cached }, 5), {
      version: 6,
      since: 5,
      ops: [],
    });

    assert.deepEqual(snapshotReply(base(), { version: 6, value: current }, 4), {
      version: 6,
      value: current,
    });

    const reply = snapshotReply(base(), { version: 6, value: cached }, 5);

    assert.equal(store.apply(reply), "applied");
    assert.equal(store.raw, cached);
    assert.equal(store.version, 6);
  });
});
