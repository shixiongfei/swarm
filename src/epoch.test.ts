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
import { classifyFailure, createDecider, createEpoch } from "./epoch.ts";
import { SwarmError } from "./errors.ts";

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

});

describe("classifyFailure", () => {
  test("expected for cancelled and closed errors", () => {
    const cancelled = new SwarmError("cancelled", "CANCELLED", "x");
    const closed = new SwarmError("failed", "CLOSED", "x");

    const isCancelled = (e: unknown) =>
      e instanceof SwarmError && e.code === "CANCELLED";
    const isClosed = (e: unknown) =>
      e instanceof SwarmError && e.code === "CLOSED";

    assert.equal(
      classifyFailure(cancelled, { cancelled: isCancelled }).kind,
      "expected",
    );
    assert.equal(
      classifyFailure(closed, { closed: isClosed }).kind,
      "expected",
    );
    assert.equal(
      classifyFailure(closed, { cancelled: isCancelled, closed: isClosed })
        .kind,
      "expected",
    );
  });

  test("cancelled takes priority over retriable", () => {
    const error = new SwarmError("cancelled", "CANCELLED", "x", true);

    const failure = classifyFailure(error, {
      cancelled: (e) => e instanceof SwarmError && e.code === "CANCELLED",
      retriable: (e) => e instanceof SwarmError && e.retriable,
    });

    assert.equal(failure.kind, "expected");
  });

  test("retryable only when the predicate accepts it", () => {
    const error = new SwarmError("timeout", "TIMEOUT", "x", true);

    assert.equal(
      classifyFailure(error, { retriable: (e) => e === error }).kind,
      "retryable",
    );
    assert.equal(classifyFailure(error).kind, "fatal");
  });

  test("wraps a non-Error cause", () => {
    const failure = classifyFailure("boom");

    assert.equal(failure.kind, "fatal");
    assert.ok(failure.cause instanceof Error);
    assert.equal(failure.cause.message, "boom");
  });
});

describe("createDecider", () => {
  test("expected stops, fatal raises, retryable retries", () => {
    const decider = createDecider();
    const cause = new Error("x");

    assert.deepEqual(decider.decide({ kind: "expected", cause }), {
      action: "stop",
    });
    assert.deepEqual(decider.decide({ kind: "fatal", cause }), {
      action: "raise",
      error: cause,
    });
    assert.deepEqual(decider.decide({ kind: "retryable", cause }), {
      action: "retry",
      cause,
    });
  });
});
