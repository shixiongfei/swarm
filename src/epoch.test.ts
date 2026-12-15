/*
 * epoch.test.ts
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
import { createEpoch } from "./epoch.ts";

describe("epoch", () => {
  test("assigns a strictly increasing id to every epoch", () => {
    const first = createEpoch();
    const second = createEpoch();
    const child = first.child();

    assert.ok(second.id > first.id);
    assert.ok(child.id > second.id);
  });

  test("a child stays live while its parent is live", () => {
    const parent = createEpoch();
    const child = parent.child();
    const grandchild = child.child();

    assert.equal(parent.live, true);
    assert.equal(child.live, true);
    assert.equal(grandchild.live, true);
  });

  test("aborting a parent cascades to every descendant", () => {
    const parent = createEpoch();
    const child = parent.child();
    const grandchild = child.child();

    parent.abort();

    assert.equal(parent.live, false);
    assert.equal(child.live, false);
    assert.equal(grandchild.live, false);
    assert.equal(parent.signal.aborted, true);
    assert.equal(child.signal.aborted, true);
    assert.equal(grandchild.signal.aborted, true);
  });

  test("aborting is idempotent", () => {
    const parent = createEpoch();
    const child = parent.child();

    parent.abort();
    parent.abort();
    child.abort();

    assert.equal(parent.live, false);
    assert.equal(child.live, false);
  });

  test("a child born to a finished parent is born aborted", () => {
    const parent = createEpoch();

    parent.abort();
    const lateChild = parent.child();

    assert.equal(lateChild.live, false);
    assert.equal(lateChild.ended, false);
    assert.equal(lateChild.signal.aborted, true);
    assert.deepEqual(parent.children(), []);
  });

  test("aborting a child leaves the parent live", () => {
    const parent = createEpoch();
    const child = parent.child();
    const sibling = parent.child();

    child.abort();

    assert.equal(parent.live, true);
    assert.equal(child.live, false);
    assert.equal(sibling.live, true);
  });

  test("an attached signal aborts the epoch", () => {
    const controller = new AbortController();
    const epoch = createEpoch(undefined, controller.signal);

    assert.equal(epoch.live, true);

    controller.abort();

    assert.equal(epoch.live, false);
    assert.equal(epoch.signal.aborted, true);
  });

  test("an already aborted signal finishes the epoch immediately", () => {
    const controller = new AbortController();

    controller.abort();

    const epoch = createEpoch(undefined, controller.signal);

    assert.equal(epoch.live, false);
    assert.equal(epoch.signal.aborted, true);
  });

  test("aborting an attached signal leaves the parent live", () => {
    const parent = createEpoch();
    const controller = new AbortController();
    const child = createEpoch(parent, controller.signal);

    controller.abort();

    assert.equal(child.live, false);
    assert.equal(parent.live, true);
  });

  test("exposes its live direct children", () => {
    const parent = createEpoch();
    const first = parent.child();
    const second = parent.child();

    assert.deepEqual(
      parent.children().map((child) => child.id),
      [first.id, second.id],
    );

    first.abort();

    assert.deepEqual(
      parent.children().map((child) => child.id),
      [second.id],
    );
  });

  test("aborting a parent clears its children", () => {
    const parent = createEpoch();
    parent.child();
    parent.child();

    parent.abort();

    assert.deepEqual(parent.children(), []);
  });

  test("ended tracks only a finish issued by the epoch itself", () => {
    const parent = createEpoch();
    const child = parent.child();

    parent.abort();

    assert.equal(child.live, false);
    assert.equal(child.ended, false);

    child.abort();

    assert.equal(child.ended, true);
  });

  test("aborting marks the epoch ended", () => {
    const epoch = createEpoch();

    epoch.abort();

    assert.equal(epoch.ended, true);
    assert.equal(epoch.live, false);
  });
});
