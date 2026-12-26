/*
 * replica.test.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import assert from "node:assert/strict";
import { test } from "node:test";
import { createEpoch } from "./epoch.ts";
import { createReplica } from "./replica.ts";
import type { Node } from "./node.ts";

const tick = () => new Promise<void>((resolve) => setImmediate(resolve));

function fakeNode(call: (...args: unknown[]) => unknown) {
  const errors: Error[] = [];

  const node = {
    epoch: createEpoch(),
    events: {
      listenerCount: () => 1,
      emit: (_type: string, error: Error) => errors.push(error),
    },
    call,
  } as unknown as Node;

  return { node, errors };
}

test("tracks a snapshot and a delta as one revision", () => {
  const { node } = fakeNode(() => Promise.reject(new Error("unused")));
  const ops: unknown[] = [];
  const replica = createReplica<{ v: number }>(node, "state", {
    onUpdate: (_value, _changed, received) => ops.push(received),
  });

  replica.receive({ version: 1, value: { v: 1 } });

  assert.deepEqual(replica.revision, {
    version: 1,
    value: { v: 1 },
  });

  replica.receive({ version: 2, since: 1, ops: [["set", ["v"], 2]] });

  assert.deepEqual(replica.revision, {
    version: 2,
    value: { v: 2 },
  });
  assert.deepEqual(ops, [undefined, [["set", ["v"], 2]]]);
});

test("reports the pull failure and a throwing error handler", async () => {
  const { node, errors } = fakeNode(() =>
    Promise.reject(new Error("pull failed")),
  );
  const replica = createReplica(node, "state", {
    onError: () => {
      throw new Error("handler failed");
    },
  });

  await replica.sync();
  await tick();

  assert.deepEqual(
    errors.map((error) => error.message),
    ["pull failed", "handler failed"],
  );
});

test("normalizes a non-error pull failure", async () => {
  const { node, errors } = fakeNode(() => Promise.reject("pull failed"));
  const replica = createReplica(node, "state");

  await replica.sync();
  await tick();

  assert.equal(errors.length, 1);
  assert.ok(errors[0] instanceof Error);
  assert.equal(errors[0]?.message, "pull failed");
});

test("sync after close never calls the service", async () => {
  let calls = 0;
  const { node } = fakeNode(() => {
    calls += 1;
    return Promise.resolve({ version: 1, value: { v: 1 } });
  });
  const replica = createReplica<{ v: number }>(node, "state");

  replica.close();
  await replica.sync();

  assert.equal(calls, 0);
});

test("reports a synchronous call failure", async () => {
  const { node, errors } = fakeNode(() => {
    throw new Error("sync throw");
  });
  const replica = createReplica(node, "state");

  await replica.sync();
  await tick();

  assert.deepEqual(
    errors.map((error) => error.message),
    ["sync throw"],
  );
});

test("ignores frames received after close", () => {
  const { node } = fakeNode(() => Promise.reject(new Error("unused")));
  const replica = createReplica<{ v: number }>(node, "state");

  replica.close();
  replica.receive({ version: 1, value: { v: 1 } });

  assert.equal(replica.revision, undefined);
});

test("close is idempotent", () => {
  const { node } = fakeNode(() => Promise.reject(new Error("unused")));
  const replica = createReplica<{ v: number }>(node, "state");

  replica.receive({ version: 1, value: { v: 1 } });
  replica.close();
  replica.close();

  assert.equal(replica.revision, undefined);
});
