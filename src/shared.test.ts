/*
 * shared.test.ts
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
import { Node } from "./node.ts";
import { defineService, sharedTopic } from "./shared.ts";
import { freePort, waitFor } from "./testutil.ts";
import { SwarmError } from "./errors.ts";
import type { CallContext } from "./local.ts";

function counterService() {
  return defineService({
    name: "counter",
    state: () => 0,
    actions: ({ state }) => ({
      add: (_ctx: CallContext, delta: number) => state.update((n) => n + delta),
      value: (_ctx: CallContext) => state.get(),
    }),
  });
}

async function pair(cluster: string) {
  const a = new Node({ cluster });
  const b = new Node({ cluster });
  const addr = `tcp://127.0.0.1:${await freePort()}`;

  await a.listen(addr);
  await b.connect(addr);

  return { a, b };
}

describe("defineService", () => {
  test("serves state and follows it across nodes", async (t) => {
    const { a, b } = await pair("shared");
    const counter = counterService();
    const seen: number[] = [];

    t.after(() => {
      a.close();
      b.close();
    });

    const errors: Error[] = [];
    const hooks: Error[] = [];

    b.events.on("error", (error) => errors.push(error));

    const view = await counter.follow(b, {
      onError: (error) => hooks.push(error),
    });

    assert.equal(errors.length, 1);
    assert.equal(hooks.length, 1);
    assert.equal(hooks[0], errors[0]);
    assert.ok(hooks[0] instanceof Error);
    assert.equal(view.local.state, undefined);

    await counter.serve().attach(a);
    await waitFor(() => view.local.state !== undefined);

    assert.equal(view.local.state, 0);

    const value: number = await view.value();

    assert.equal(value, 0);

    view.local.onChange((next) => seen.push(next));

    await view.add(3);
    await waitFor(() => view.local.state === 3);

    assert.equal(view.local.state, 3);
    assert.deepEqual(seen, [3]);

    view.local.unfollow();

    await view.add(1);
    assert.equal(view.local.state, 3);
  });

  test("serves state and actions initialized asynchronously", async (t) => {
    const { a, b } = await pair("shared-async");
    const counter = defineService({
      name: "counter",
      state: async () => {
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
        return 7;
      },
      actions: async ({ state }) => ({
        add: (_ctx: CallContext, delta: number) =>
          state.update((n) => n + delta),
        value: (_ctx: CallContext) => state.get(),
      }),
    });
    const plain = defineService({
      name: "plain-async",
      actions: async () => ({ ping: async () => "pong" }),
    });
    const lazy = defineService({
      name: "lazy-thenable",
      state: () => 3,
      actions: () =>
        ({
          then(resolve: (m: { value: (_ctx: CallContext) => number }) => void) {
            resolve({ value: (_ctx: CallContext) => 7 });
          },
        }) as unknown as { value: (_ctx: CallContext) => number },
    });

    t.after(() => {
      a.close();
      b.close();
    });

    await counter.serve().attach(a);
    await plain.serve().attach(a);
    await lazy.serve().attach(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "lazy-thenable"),
    );

    const view = await counter.follow(b);

    assert.equal(view.local.state, 7);
    assert.equal(await view.value(), 7);

    await view.add(3);
    await waitFor(() => view.local.state === 10);

    assert.equal(view.local.state, 10);
    assert.equal(await plain.remote(b).ping(), "pong");

    const lazyView = await lazy.follow(b);

    assert.equal(lazyView.local.state, 3);
    assert.equal(await lazyView.value(), 7);
  });

  test("shares one feed between followers and releases it with the last view", async (t) => {
    const { a, b } = await pair("shared-feed");
    const counter = counterService();

    t.after(() => {
      a.close();
      b.close();
    });

    await counter.serve().attach(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "counter"),
    );

    const originalCall = b.call.bind(b);
    const originalWatch = b.watch.bind(b);
    const originalSubscribe = b.subscribe.bind(b);
    let pulls = 0;
    let watches = 0;
    let subscriptions = 0;

    b.call = ((...args: Parameters<typeof b.call>) => {
      if (args[0] === "counter" && args[1] === "$snapshot") {
        pulls++;
      }

      return originalCall(...args);
    }) as typeof b.call;
    b.watch = ((...args: Parameters<typeof b.watch>) => {
      watches++;

      return originalWatch(...args);
    }) as typeof b.watch;
    b.subscribe = ((...args: Parameters<typeof b.subscribe>) => {
      subscriptions++;

      return originalSubscribe(...args);
    }) as typeof b.subscribe;

    const views = [] as Array<Awaited<ReturnType<typeof counter.follow>>>;

    for (let i = 0; i < 100; i++) {
      views.push(await counter.follow(b));
    }

    assert.equal(pulls, 1);
    assert.equal(watches, 1);
    assert.equal(subscriptions, 1);

    for (const view of views) {
      assert.equal(view.local.state, 0);
    }

    const first = views[0]!;
    const last = views.at(-1)!;

    for (const view of views.slice(0, -1)) {
      view.local.unfollow();
    }

    await last.add(2);
    await waitFor(() => last.local.state === 2);

    assert.equal(first.local.state, 0);

    last.local.unfollow();

    await counter.follow(b);

    assert.equal(pulls, 2);
    assert.equal(watches, 2);
    assert.equal(subscriptions, 2);
  });

  test("rejects a reserved action, and serves a stateless service for calls only", async (t) => {
    const node = new Node({ cluster: "shared-guard" });

    t.after(() => node.close());

    const reserved = defineService({
      name: "reserved",
      state: () => 0,
      actions: () => ({ local: () => 0 }),
    });
    const plain = defineService({
      name: "plain",
      actions: () => ({ ping: () => "pong" }),
    });

    await assert.rejects(
      reserved.serve().attach(node),
      (error: SwarmError) =>
        error instanceof SwarmError && error.code === "RESERVED_ACTION",
    );

    await assert.rejects(
      plain.follow(node),
      (error: SwarmError) =>
        error instanceof SwarmError && error.code === "NO_STATE",
    );

    await plain.serve().attach(node);

    const controller = new AbortController();
    controller.abort();

    assert.equal(await plain.remote(node).ping(), "pong");
    await assert.rejects(
      plain.remote(node, { signal: controller.signal }).ping(),
      (error: SwarmError) =>
        error instanceof SwarmError && error.code === "CANCELLED",
    );
  });

  test("ignores a snapshot older than the one already applied", async (t) => {
    const { a, b } = await pair("shared-order");
    const counter = counterService();
    const topic = sharedTopic("counter");

    t.after(() => {
      a.close();
      b.close();
    });

    await counter.serve().attach(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "counter"),
    );

    const view = await counter.follow(b);

    b.publish(topic, { version: 1, value: 9 });
    await new Promise<void>((resolve) => setTimeout(resolve, 20));

    assert.equal(view.local.state, 0);

    b.publish(topic, { version: Date.now() + 10_000, value: 7 });
    await waitFor(() => view.local.state === 7);

    assert.equal(view.local.state, 7);
  });
});
