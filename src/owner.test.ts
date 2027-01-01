/*
 * owner.test.ts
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
import { createOwner } from "./owner.ts";
import { createEpoch } from "./epoch.ts";
import { snapshotMethod } from "./store.ts";
import { waitFor } from "./testutil.ts";
import type { Node } from "./node.ts";
import type { Instance, InstancePhase, WatchEvent } from "./registry.ts";

type Call = { service: string; method: string; args: unknown[] };

function fakeNode(nodeId: string) {
  const calls: Call[] = [];
  const frames: unknown[] = [];
  const instances = new Map<string, Map<string, Instance>>();
  const watchers = new Set<(event: WatchEvent) => void>();
  const subscribers = new Set<(input: unknown) => void>();
  const handovers = new Map<string, unknown>();
  const fallible = new Set<string>();
  const stalled = new Set<string>();
  const timeouts: Array<number | undefined> = [];
  const launchedAtTimeout: number[] = [];
  const errors: Error[] = [];

  const allInstances = (service?: string): Instance[] => {
    if (service !== undefined) {
      return [...(instances.get(service)?.values() ?? [])];
    }

    return [...instances.values()].flatMap((bucket) => [...bucket.values()]);
  };

  const node = {
    nodeId,
    epoch: createEpoch(),
    isOpen: true,
    isClosed: false,
    events: {
      listenerCount: () => 1,
      emit: (_event: "error", error: Error) => {
        errors.push(error);
      },
    },
    watch(_service: string, handler: (event: WatchEvent) => void) {
      watchers.add(handler);

      return () => watchers.delete(handler);
    },
    subscribe(_topic: string, handler: (input: unknown) => void) {
      subscribers.add(handler);

      return () => subscribers.delete(handler);
    },
    publish(_topic: string, frame: unknown) {
      frames.push(frame);
    },
    call(service: string, method: string, ...args: unknown[]) {
      calls.push({ service, method, args });

      return Promise.resolve({ version: 4, value: 1 });
    },
    callTo(
      peer: string,
      service: string,
      method: string,
      args: unknown[],
      options?: { timeout?: number },
    ) {
      calls.push({ service, method, args });
      timeouts.push(options?.timeout);

      if (fallible.has(peer)) {
        return Promise.reject(new Error("unreachable"));
      }

      if (stalled.has(peer)) {
        return new Promise((_resolve, reject) => {
          setTimeout(() => {
            launchedAtTimeout.push(calls.length);
            reject(new Error("timeout"));
          }, options?.timeout ?? 5000);
        });
      }

      return Promise.resolve(handovers.get(peer));
    },
    registrations: () => allInstances(),
  };

  const instance = (id: string, phase: InstancePhase): Instance => ({
    service: "svc",
    nodeId: id,
    meta: { stateful: true, startup: 1, phase },
  });

  return {
    node: node as unknown as Node,
    calls,
    frames,
    handovers,
    fallible,
    stalled,
    timeouts,
    launchedAtTimeout,
    errors,
    track: (event: WatchEvent) => {
      let bucket = instances.get(event.instance.service);

      if (bucket === undefined) {
        bucket = new Map();
        instances.set(event.instance.service, bucket);
      }

      if (event.type === "up") {
        bucket.set(event.instance.nodeId, event.instance);
      } else {
        bucket.delete(event.instance.nodeId);
      }

      for (const watcher of watchers) {
        watcher(event);
      }
    },
    feed: (frame: unknown) => {
      for (const subscriber of subscribers) {
        subscriber(frame);
      }
    },
    up: (id: string) => ({
      type: "up" as const,
      instance: instance(id, "owner"),
    }),
    down: (id: string) => ({
      type: "down" as const,
      instance: instance(id, "owner"),
    }),
  };
}

describe("owner replication", () => {
  test("pulls a baseline when an owner appears before the candidate has one", async () => {
    const fake = fakeNode("me");
    const owner = createOwner<number>(fake.node, "svc");
    const stop = owner.start(() => {});
    const session = await owner.open((previous) => previous ?? 0);

    assert.equal(fake.calls.length, 0);

    fake.track(fake.up("other"));

    await waitFor(() => fake.calls.length === 1);

    const call = fake.calls[0];

    assert.equal(call?.service, "svc");
    assert.equal(call?.method, snapshotMethod);

    session.close(false);
    stop();
  });

  test("repairs a broken delta chain instead of keeping a poisoned baseline", async () => {
    const fake = fakeNode("me");
    const owner = createOwner<number>(fake.node, "svc");
    const stop = owner.start(() => {});

    fake.feed({ version: 9, since: 8, ops: [] });

    await waitFor(() => fake.calls.length === 1);

    assert.equal(fake.calls[0]?.method, snapshotMethod);

    fake.feed({ version: 5, since: 4, ops: [] });

    await new Promise((resolve) => setTimeout(resolve, 10));

    assert.equal(fake.calls.length, 1);

    stop();
  });

  test("does not assert ownership over another node's registration", async () => {
    const fake = fakeNode("me");
    const owner = createOwner<number>(fake.node, "svc");
    const stop = owner.start(() => {});
    const session = await owner.open((previous) => previous ?? 0);

    fake.track(fake.up("other"));

    await new Promise((resolve) => setTimeout(resolve, 10));

    assert.deepEqual(fake.frames, []);

    fake.track(fake.down("other"));
    fake.track(fake.up("me"));

    await waitFor(() => fake.frames.length === 1);

    session.close(false);
    stop();
  });

  test("publishes one baseline per ownership, not per phase echo", async () => {
    const fake = fakeNode("me");
    const owner = createOwner<number>(fake.node, "svc");
    const stop = owner.start(() => {});
    const session = await owner.open((previous) => previous ?? 0);

    fake.track(fake.up("me"));

    await waitFor(() => fake.frames.length === 1);

    fake.track(fake.up("me"));
    fake.track(fake.up("me"));

    await new Promise((resolve) => setTimeout(resolve, 10));

    assert.equal(fake.frames.length, 1);

    session.close(false);
    stop();
  });

  describe("demotion handover", () => {
    test("keeps the last written value as a snapshot after demotion", async () => {
      const fake = fakeNode("me");
      const owner = createOwner<number>(fake.node, "svc");
      const stop = owner.start(() => {});
      const session = await owner.open((previous) => previous ?? 0);

      session.state.set(7);
      await waitFor(() => fake.frames.length === 1);

      assert.equal(owner.elect(), false);

      session.close(true);

      const reply = owner.snapshot(null);

      assert.equal(typeof reply, "object");
      assert.equal((reply as { value: number }).value, 7);

      stop();
    });

    test("takes the highest version from peer handovers as the baseline", async () => {
      const fake = fakeNode("me");

      fake.track(fake.up("a"));
      fake.track(fake.up("b"));
      fake.handovers.set("a", { version: 10, value: 10 });
      fake.handovers.set("b", { version: 20, value: 20 });
      fake.fallible.add("c");

      const owner = createOwner<number>(fake.node, "svc");
      const stop = owner.start(() => {});
      const session = await owner.open((previous) => previous ?? 0);

      assert.equal(session.state.get(), 20);

      session.close(false);
      stop();
    });

    test("a stalled peer does not delay the healthy ones", async () => {
      const fake = fakeNode("me");

      fake.track(fake.up("a"));
      fake.track(fake.up("b"));
      fake.handovers.set("a", { version: 10, value: 10 });
      fake.handovers.set("b", { version: 20, value: 20 });
      fake.stalled.add("a");

      const owner = createOwner<number>(fake.node, "svc");
      const stop = owner.start(() => {});
      const session = await owner.open((previous) => previous ?? 0);

      assert.equal(session.state.get(), 20);
      assert.deepEqual(fake.timeouts, [200, 200]);
      assert.deepEqual(fake.launchedAtTimeout, [2]);

      session.close(false);
      stop();
    });

    test("uses the local final when every peer is unreachable", async () => {
      const fake = fakeNode("me");

      fake.track(fake.up("a"));
      fake.fallible.add("a");

      const owner = createOwner<number>(fake.node, "svc");
      const stop = owner.start(() => {});
      const first = await owner.open((previous) => previous ?? 3);

      first.state.set(9);
      await waitFor(() => fake.frames.length === 1);

      assert.equal(owner.elect(), false);

      first.close(true);

      let seen: number | undefined;
      const second = await owner.open((previous) => {
        seen = previous;
        return previous ?? 3;
      });

      assert.equal(seen, 9);
      assert.equal(second.state.get(), 9);

      const prior = owner.snapshot(null) as { version: number };

      second.close(false);

      const replaced = await owner.open((previous) => (previous ?? 0) + 1);

      assert.equal(replaced.state.get(), 10);

      const frame = owner.snapshot(null) as {
        version: number;
        value: number;
      };

      assert.equal(frame.value, 10);
      assert.ok(frame.version > prior.version);

      replaced.close(false);
      stop();
    });

    test("merges older handovers into the winner as base", async () => {
      const fake = fakeNode("me");

      fake.track(fake.up("a"));
      fake.track(fake.up("b"));
      fake.track(fake.up("c"));
      fake.handovers.set("a", { version: 30, value: ["a", "b"] });
      fake.handovers.set("b", { version: 10, value: ["a"] });
      fake.handovers.set("c", { version: 20, value: ["b", "c"] });

      let seenBase: string[] | undefined;
      let seenOthers: string[][] | undefined;
      const owner = createOwner<string[]>(fake.node, "svc", {
        merge: (base, others) => {
          seenBase = base;
          seenOthers = [...others];

          return [...new Set([...base, ...others.flat()])];
        },
      });
      const stop = owner.start(() => {});
      const session = await owner.open((previous) => previous ?? []);

      assert.deepEqual(seenBase, ["a", "b"]);
      assert.deepEqual(seenOthers, [["a"], ["b", "c"]]);
      assert.deepEqual(session.state.get(), ["a", "b", "c"]);

      const frame = owner.snapshot(null) as {
        version: number;
        value: string[];
      };

      assert.deepEqual(frame.value, ["a", "b", "c"]);
      assert.ok(frame.version > 30);

      session.close(false);
      stop();
    });

    test("keeps the winner revision when merge returns base", async () => {
      const fake = fakeNode("me");

      fake.track(fake.up("a"));
      fake.track(fake.up("b"));
      fake.handovers.set("a", { version: 10, value: 1 });
      fake.handovers.set("b", { version: 30, value: 3 });

      const owner = createOwner<number>(fake.node, "svc", {
        merge: (base) => base,
      });
      const stop = owner.start(() => {});
      const session = await owner.open((previous) => previous ?? 0);

      assert.deepEqual(owner.snapshot(null), { version: 30, value: 3 });

      session.close(false);
      stop();
    });

    test("falls back to the winner and reports when merge throws", async () => {
      const fake = fakeNode("me");

      fake.track(fake.up("a"));
      fake.track(fake.up("b"));
      fake.handovers.set("a", { version: 10, value: 1 });
      fake.handovers.set("b", { version: 30, value: 3 });

      const owner = createOwner<number>(fake.node, "svc", {
        merge: () => {
          throw new Error("merge failed");
        },
      });
      const stop = owner.start(() => {});
      const session = await owner.open((previous) => previous ?? 0);

      assert.deepEqual(owner.snapshot(null), { version: 30, value: 3 });
      assert.deepEqual(
        fake.errors.map((error) => error.message),
        ["merge failed"],
      );

      session.close(false);
      stop();
    });

    test("keeps one candidate per version and skips merge alone", async () => {
      const fake = fakeNode("me");

      fake.track(fake.up("a"));
      fake.track(fake.up("b"));
      fake.handovers.set("a", { version: 10, value: 1 });
      fake.handovers.set("b", { version: 10, value: 2 });

      let calls = 0;
      const owner = createOwner<number>(fake.node, "svc", {
        merge: (base) => {
          calls += 1;

          return base;
        },
      });
      const stop = owner.start(() => {});
      const session = await owner.open((previous) => previous ?? 0);

      assert.equal(calls, 0);
      assert.deepEqual(owner.snapshot(null), { version: 10, value: 1 });

      session.close(false);
      stop();
    });
  });

  test("refuses to open a session after it has been stopped", async () => {
    const fake = fakeNode("me");
    const owner = createOwner<number>(fake.node, "svc");
    const stop = owner.start(() => {});

    stop();

    await assert.rejects(owner.open((previous) => previous ?? 0), { code: "CANCELLED" });
    assert.equal(fake.calls.length, 0);
  });
});
