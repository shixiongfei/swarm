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
import { defineService } from "./shared.ts";
import { sharedTopic } from "./feed.ts";
import type { CallResult } from "./router.ts";
import { freePort, waitFor } from "./testutil.ts";
import { SwarmError } from "./errors.ts";
import type { CallContext } from "./local.ts";

function counterService(resetState?: boolean) {
  return defineService({
    name: "counter",
    resetState,
    state: () => 0,
    actions: ({ state }) => ({
      add: (_ctx: CallContext, delta: number) => state.update((n) => n + delta),
      value: (_ctx: CallContext) => state.get(),
    }),
  });
}

function workerService() {
  return defineService({
    name: "worker",
    actions: ({ node }) => ({
      id: (_ctx: CallContext) => node.nodeId,
      echo: (_ctx: CallContext, value: number) => value,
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

    assert.equal(errors.length, 0);
    assert.equal(hooks.length, 1);
    assert.equal((hooks[0] as SwarmError).code, "NOT_FOUND");
    assert.equal(view.local.state, undefined);

    await counter.serve().attach(a);
    await view.local.ready;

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

    a.register("broken", {
      $snapshot: () => {
        throw new SwarmError("failed", "FAILED", "boom", false);
      },
    });

    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "broken"),
    );

    const broken = defineService({ name: "broken", state: () => 0 });
    const failed = await broken.follow(b, {
      onError: (error) => hooks.push(error),
    });

    assert.equal(errors.length, 1);
    assert.equal(hooks.length, 2);
    assert.equal((hooks[1] as SwarmError).code, "FAILED");
    assert.equal(failed.local.state, undefined);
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
      b
        .registrations()
        .some((instance) => instance.service === "lazy-thenable"),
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

  test("calls every stateless instance and types each result", async (t) => {
    const { a, b } = await pair("shared-all");
    const worker = workerService();

    t.after(() => {
      a.close();
      b.close();
    });

    await worker.serve().attach(a);
    await worker.serve().attach(b);
    await waitFor(
      () =>
        a
          .snapshot()
          .services.filter((instance) => instance.service === "worker")
          .length === 2,
    );

    const results: CallResult<number>[] = await worker.all(a).echo(4);
    const values: number[] = results.flatMap((result) =>
      result.ok ? [result.value] : [],
    );

    assert.equal(results.length, 2);
    assert.deepEqual(values, [4, 4]);

    const ids = (await worker.all(a).id()).flatMap((result) =>
      result.ok ? [result.value] : [],
    );

    assert.deepEqual([...ids].sort(), [a.nodeId, b.nodeId].sort());
  });

  test("targets one stateless instance by node id", async (t) => {
    const { a, b } = await pair("shared-to");
    const worker = workerService();

    t.after(() => {
      a.close();
      b.close();
    });

    await worker.serve().attach(a);
    await worker.serve().attach(b);
    await waitFor(
      () =>
        a
          .snapshot()
          .services.filter((instance) => instance.service === "worker")
          .length === 2,
    );

    assert.equal(await worker.to(a, b.nodeId).id(), b.nodeId);
    assert.equal(await worker.to(a, a.nodeId).id(), a.nodeId);

    await assert.rejects(
      worker.to(a, "missing").id(),
      (error: SwarmError) => error.code === "NOT_FOUND",
    );
  });

  test("elects one writer and hands over state when it closes", async (t) => {
    const scenarios = [
      { cluster: "shared-owner", resetState: undefined, expected: 5 },
      { cluster: "shared-owner-reset", resetState: true, expected: 0 },
    ];

    for (const scenario of scenarios) {
      const { a, b } = await pair(scenario.cluster);

      t.after(() => {
        a.close();
        b.close();
      });

      const counter = counterService(scenario.resetState);

      await counter.serve().attach(a);
      await counter.serve().attach(b);

      await waitFor(() => a.has("counter") !== b.has("counter"));

      const owner = a.has("counter") ? a : b;
      const standby = owner === a ? b : a;
      const view = await counter.follow(standby);

      await view.local.ready;

      assert.equal(view.local.state, 0);

      await counter.to(standby, owner.nodeId).add(5);
      await waitFor(() => view.local.state === 5);

      owner.close();
      await waitFor(() => standby.has("counter"), 3000);

      assert.equal(await counter.remote(standby).value(), scenario.expected);

      await counter.remote(standby).add(1);

      assert.equal(
        await counter.remote(standby).value(),
        scenario.expected + 1,
      );
    }
  });

  test("hands over to the next candidate when an owner's initial throws", async (t) => {
    const nodes = [0, 1, 2].map(
      () => new Node({ cluster: "shared-owner-throws" }),
    );
    const ranked = [...nodes].sort(
      (x, y) => x.startup - y.startup || x.nodeId.localeCompare(y.nodeId),
    );
    const failing = ranked[1];

    const defs = ranked.map((node) =>
      defineService({
        name: "counter",
        resetState: true,
        state: () => {
          if (node === failing) {
            throw new Error("initial boom");
          }

          return 0;
        },
        actions: ({ state }) => ({
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    );

    const first = `tcp://127.0.0.1:${await freePort()}`;
    const second = `tcp://127.0.0.1:${await freePort()}`;

    t.after(() => {
      for (const node of nodes) {
        node.close();
      }
    });

    await nodes[0].listen(first);
    await nodes[1].listen(second);
    await nodes[1].connect(first);
    await nodes[2].connect(first);
    await nodes[2].connect(second);

    const errors: Error[] = [];

    for (const node of nodes) {
      node.events.on("error", (error) => errors.push(error));
    }

    const services = defs.map((def) => def.serve());

    await services[0].attach(ranked[0]);

    await Promise.all(
      ranked
        .slice(1)
        .map((node) => node.waitFor("counter", { timeout: 2000 })),
    );

    await services[1].attach(ranked[1]);
    await services[2].attach(ranked[2]);

    await waitFor(() => ranked[0].has("counter"));
    assert.equal(errors.length, 0);

    services[0].detach();

    await waitFor(() => ranked[2].has("counter"), 3000);

    assert.equal(errors.length, 1);
    assert.equal(errors[0].message, "initial boom");
    assert.equal(services[1].state, "waiting");
    assert.equal(await defs[2].remote(ranked[2]).value(), 0);
  });

  test("resets above a snapshot whose version is ahead of the clock", async (t) => {
    const { a, b } = await pair("shared-reset-version");
    const counter = counterService(true);
    const topic = sharedTopic("counter");

    t.after(() => {
      a.close();
      b.close();
    });

    await counter.serve().attach(a);
    await counter.serve().attach(b);

    await waitFor(() => a.has("counter") !== b.has("counter"));

    const owner = a.has("counter") ? a : b;
    const standby = owner === a ? b : a;
    const view = await counter.follow(standby);

    await view.local.ready;

    owner.publish(topic, { version: Date.now() + 60_000, value: 5 });
    await waitFor(() => view.local.state === 5);

    owner.close();
    await waitFor(() => standby.has("counter"), 3000);

    assert.equal(await counter.remote(standby).value(), 0);

    await waitFor(() => view.local.state === 0);
  });

  test("steps down when a better instance appears", async (t) => {
    const { a, b } = await pair("shared-stepdown");

    t.after(() => {
      a.close();
      b.close();
    });

    const counter = counterService();

    await counter.serve().attach(a);
    await waitFor(() => a.has("counter"));

    b.register("counter", { value: () => 0 }, { startup: 0 });
    await waitFor(() => !a.has("counter"), 3000);

    assert.equal(a.has("counter"), false);
    assert.equal(
      a.snapshot().services.filter((instance) => instance.service === "counter")
        .length,
      1,
    );
  });

  test("keeps a standby from initializing the state", async (t) => {
    const { a, b } = await pair("shared-candidate");

    t.after(() => {
      a.close();
      b.close();
    });

    let inits = 0;
    const counter = defineService({
      name: "counter",
      state: () => {
        inits += 1;
        return 0;
      },
      actions: ({ state }) => ({
        add: (_ctx: CallContext, delta: number) =>
          state.update((n) => n + delta),
        value: (_ctx: CallContext) => state.get(),
      }),
    });

    await counter.serve().attach(a);
    await waitFor(() => a.has("counter"));

    await waitFor(() =>
      b.registrations().some((instance) => instance.nodeId === a.nodeId),
    );

    await counter.serve().attach(b);
    await waitFor(() => a.has("counter") !== b.has("counter"));

    assert.equal(inits, 1);
  });

  test("detaches the service when the attach is still in flight", async (t) => {
    const { a, b } = await pair("shared-detach-attaching");

    t.after(() => {
      a.close();
      b.close();
    });

    const counter = counterService();
    const service = counter.serve();
    const pending = service.attach(a);

    service.detach();
    await pending;

    assert.equal(a.has("counter"), false);
    assert.equal(service.state, "idle");
    assert.equal(service.node, undefined);

    await service.attach(b);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "counter"),
    );
  });

  test("republishes the winner's state once it is left alone", async (t) => {
    const { a, b } = await pair("shared-assert");

    t.after(() => {
      a.close();
      b.close();
    });

    const counter = counterService();

    await counter.serve().attach(a);
    await counter.serve().attach(b);
    await waitFor(() => a.has("counter") !== b.has("counter"));

    const owner = a.has("counter") ? a : b;
    const standby = owner === a ? b : a;
    let publishes = 0;

    owner.subscribe(sharedTopic("counter"), () => {
      publishes++;
    });

    standby.register(
      "counter",
      { value: () => 0 },
      { startup: Number.MAX_SAFE_INTEGER },
    );
    await waitFor(
      () =>
        owner
          .registrations()
          .filter((instance) => instance.service === "counter").length === 2,
    );

    assert.equal(publishes, 0);

    standby.unregister("counter");
    await waitFor(() => publishes > 0, 3000);

    assert.ok(publishes >= 1);
  });

  test("ready settles when the node closes before a snapshot arrives", async (t) => {
    const node = new Node({ cluster: "ready-close" });
    node.events.on("error", () => {});
    t.after(() => node.close());

    const view = await counterService().follow(node);

    node.close();

    assert.equal(
      await Promise.race([
        view.local.ready.then(() => "settled"),
        new Promise((resolve) => setTimeout(() => resolve("pending"), 200)),
      ]),
      "settled",
    );
  });

  test("subscribe streams state without a follow", async (t) => {
    const { a, b } = await pair("shared-subscribe");
    const counter = counterService();
    const seen: number[] = [];

    t.after(() => {
      a.close();
      b.close();
    });

    const hooks: Error[] = [];

    const off = counter.subscribe(b, (next) => seen.push(next), {
      onError: (error) => hooks.push(error),
    });

    assert.equal(typeof off, "function");
    assert.deepEqual(seen, []);
    await waitFor(() => hooks.length === 1);
    assert.equal((hooks[0] as SwarmError).code, "NOT_FOUND");

    await counter.serve().attach(a);
    await waitFor(() => seen.length === 1);

    const replayed: number[] = [];
    const offReplay = counter.subscribe(b, (next) => replayed.push(next));

    assert.deepEqual(replayed, [0]);

    await counter.remote(b).add(3);
    await waitFor(() => seen.length === 2);

    off();
    offReplay();

    await counter.remote(b).add(4);
    assert.deepEqual(seen, [0, 3]);
    assert.deepEqual(replayed, [0, 3]);

    off();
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

    const subscribed: number[] = [];
    const off = counter.subscribe(b, (next) => subscribed.push(next));

    for (let i = 0; i < 100; i++) {
      views.push(await counter.follow(b));
    }

    assert.equal(pulls, 1);
    assert.equal(watches, 1);
    assert.equal(subscriptions, 1);
    assert.deepEqual(subscribed, [0]);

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

    assert.deepEqual(subscribed, [0, 2]);
    off();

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

    assert.throws(
      () => plain.subscribe(node, () => {}),
      (error: SwarmError) =>
        error instanceof SwarmError && error.code === "NO_STATE",
    );

    await plain.serve().attach(node);

    const controller = new AbortController();
    controller.abort();

    const proxy = plain.remote(node);
    assert.equal(await proxy, proxy);
    assert.equal(Reflect.get(proxy, Symbol.toStringTag), undefined);
    assert.equal(await proxy.ping(), "pong");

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

  test("merges writes within a tick into one publish", async (t) => {
    const { a, b } = await pair("shared-coalesce");
    const seen: number[] = [];

    t.after(() => {
      a.close();
      b.close();
    });

    const counter = defineService({
      name: "counter",
      state: () => 0,
      actions: ({ state }) => ({
        burst: (_ctx: CallContext) => {
          state.update((n) => n + 1);
          state.update((n) => n + 1);
          state.update((n) => n + 1);
        },
      }),
    });

    await counter.serve().attach(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "counter"),
    );

    const view = await counter.follow(b);

    view.local.onChange((next) => seen.push(next));

    await counter.remote(a).burst();
    await waitFor(() => seen.length > 0);
    await new Promise<void>((resolve) => setTimeout(resolve, 20));

    assert.deepEqual(seen, [3]);
  });

  test("registers only while the required service is present", async (t) => {
    const { a, b } = await pair("shared-requires");
    const worker = workerService();

    const counter = defineService({
      name: "counter",
      requires: ["worker"],
      state: () => 0,
      actions: ({ state }) => ({
        value: (_ctx: CallContext) => state.get(),
      }),
    });

    const api = defineService({
      name: "api",
      requires: ["worker"],
      actions: () => ({
        ping: (_ctx: CallContext) => "pong",
      }),
    });

    const late = defineService({
      name: "late",
      requires: ["worker"],
      state: () => 0,
      actions: ({ state }) => ({
        value: (_ctx: CallContext) => state.get(),
      }),
    });

    t.after(() => {
      a.close();
      b.close();
    });

    const provider = worker.serve();
    await provider.attach(b);
    await waitFor(() =>
      a.registrations().some((instance) => instance.service === "worker"),
    );

    await counter.serve().attach(a);
    await api.serve().attach(a);

    assert.equal(a.has("counter"), true);
    assert.equal(a.has("api"), true);

    provider.detach();
    await waitFor(() => !a.has("counter") && !a.has("api"));

    await late.serve().attach(a);

    assert.equal(a.has("late"), false);

    const resumed = worker.serve();
    await resumed.attach(b);
    await waitFor(() => a.has("counter") && a.has("api") && a.has("late"));

    assert.equal(await counter.remote(a).value(), 0);
    assert.equal(await api.remote(a).ping(), "pong");
    assert.equal(await late.remote(a).value(), 0);

    const slow = defineService({
      name: "slow",
      requires: ["worker"],
      state: () => 0,
      actions: async () => {
        await new Promise<void>((resolve) => setTimeout(resolve, 30));

        return { value: (_ctx: CallContext) => 0 };
      },
    });

    const slowService = slow.serve();
    const pending = slowService.attach(a);

    await new Promise<void>((resolve) => setTimeout(resolve, 5));
    resumed.detach();
    await pending;

    assert.equal(a.has("slow"), false);
    assert.equal(slowService.state, "waiting");
  });

  test("hooks actions with the given middleware", async (t) => {
    const { a, b } = await pair("shared-hook");
    const calls: string[] = [];

    const counter = defineService({
      name: "counter",
      state: () => 0,
      hook: (next, name) => (ctx, ...args) => {
        calls.push(name);

        return next(ctx, ...args);
      },
      actions: ({ state }) => ({
        add: (_ctx: CallContext, delta: number) =>
          state.update((n) => n + delta),
        boom: (_ctx: CallContext) => {
          throw new SwarmError("failed", "FAILED", "boom", false);
        },
        value: (_ctx: CallContext) => state.get(),
      }),
    });

    t.after(() => {
      a.close();
      b.close();
    });

    await counter.serve().attach(a);

    await counter.remote(a).add(2);

    assert.equal(await counter.remote(a).value(), 2);
    assert.deepEqual(calls, ["add", "value"]);

    await assert.rejects(counter.remote(a).boom());
    assert.deepEqual(calls, ["add", "value", "boom"]);

    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "counter"),
    );

    const view = await counter.follow(b);

    assert.equal(view.local.state, 2);
    assert.deepEqual(calls, ["add", "value", "boom"]);
  });
});
