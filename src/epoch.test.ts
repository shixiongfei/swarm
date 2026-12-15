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

  test("completing a parent does not abort its descendants' signals", () => {
    const parent = createEpoch();
    const child = parent.child();

    parent.complete();

    assert.equal(parent.live, false);
    assert.equal(child.live, false);
    assert.equal(parent.signal.aborted, false);
    assert.equal(child.signal.aborted, false);
  });

  test("finish is idempotent", () => {
    const parent = createEpoch();
    const child = parent.child();

    parent.abort();
    parent.complete();
    child.abort();

    assert.equal(parent.live, false);
    assert.equal(child.live, false);
  });

  test("a late abort after complete does not cascade to later children", () => {
    const parent = createEpoch();

    parent.complete();
    const lateChild = parent.child();
    parent.abort();

    assert.equal(lateChild.signal.aborted, false);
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
});
