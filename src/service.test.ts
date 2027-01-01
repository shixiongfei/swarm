/*
 * service.test.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import { describe, test } from "node:test";
import { Node } from "./node.ts";
import { createEpoch } from "./epoch.ts";
import { defineService } from "./service.ts";
import { createFeed } from "./feed.ts";
import { sharedTopic } from "./store.ts";
import { isSnapshot, snapshotMethod } from "./store.ts";
import {
  freePort,
  instanceMeta,
  unregister,
  serve,
  waitFor,
} from "./testutil.ts";
import { isRetriable, SwarmError } from "./errors.ts";
import type { SetupOptions } from "./service.ts";
import type { StateChange } from "./feed.ts";
import type { CallContext } from "./nodelocal.ts";
import type { PassiveMode } from "./envelope.ts";
import type { Registry } from "./registry.ts";
import type { CallResult } from "./router.ts";
import type { FollowOptions } from "./view.ts";

describe("Service", () => {
  test("registers when it has no dependency", async (t) => {
    const node = new Node({ secret: "test", cluster: "service" });

    t.after(() => node.close());

    const db = await defineService({
      name: "db",
      stateless: ({ node }) => ({
        actions: () => ({ self: () => node.nodeId }),
      }),
    }).serve(node);

    assert.equal(db.status, "ready");
    assert.equal(db.node, node);
    assert.equal(owns(node, "db"), true);
  });

  test("waits for its dependency before registering", async (t) => {
    const node = new Node({ secret: "test", cluster: "service" });

    t.after(() => node.close());

    const api = defineService({
      name: "api",
      requires: ["db"],
      stateless: () => ({ actions: () => ({ ping: () => "pong" }) }),
    }).serve(node);

    await Promise.resolve();

    assert.equal((await api).status, "waiting");
    assert.equal(owns(node, "api"), false);

    await defineService({
      name: "db",
      stateless: () => ({ actions: () => ({ get: () => 1 }) }),
    }).serve(node);

    await waitFor(() => owns(node, "api"));

    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const slow = defineService({
      name: "slow",
      requires: ["db"],
      stateless: async () => {
        await gate;

        return { actions: () => ({ ping: () => "pong" }) };
      },
    }).serve(node);

    await Promise.resolve();

    assert.equal(owns(node, "slow"), false);

    release();
    await slow;

    assert.equal(owns(node, "slow"), true);
  });

  test("waits for a stateful dependency's owner and keeps it through a demotion", async (t) => {
    const node = new Node({ secret: "test", cluster: "service" });

    t.after(() => node.close());

    serve(
      node,
      "db",
      { get: () => 1 },
      {
        ...instanceMeta,
        stateful: true,
        phase: "candidate",
      },
    );

    const api = await defineService({
      name: "api",
      requires: ["db"],
      stateless: () => ({ actions: () => ({ ping: () => "pong" }) }),
    }).serve(node);

    assert.equal(api.status, "waiting");
    assert.equal(owns(node, "api"), false);

    node.register("db", {}, { ...instanceMeta, stateful: true });
    await waitFor(() => api.status === "ready");
    assert.equal(owns(node, "api"), true);

    node.register(
      "db",
      {},
      {
        ...instanceMeta,
        stateful: true,
        phase: "candidate",
      },
    );
    await Promise.resolve();
    assert.equal(api.status, "ready");
    assert.equal(owns(node, "api"), true);

    api.stop();

    assert.equal(api.status, "stopped");
  });

  test("disposes and rebuilds setup across dependency flaps", async (t) => {
    const node = new Node({ secret: "test", cluster: "service" });
    let calls = 0;
    let actions = 0;
    let disposed = 0;
    let closed = false;

    const dbOptions = {
      name: "db",
      stateless: () => ({ actions: () => ({ get: () => 1 }) }),
    };
    const db = defineService(dbOptions).serve(node);
    await defineService({
      name: "api",
      requires: ["db"],
      stateless: () => {
        calls++;
        closed = false;

        return {
          actions: () => {
            actions++;

            return {
              ping: () => {
                if (closed) {
                  throw new Error("closed");
                }

                return "pong";
              },
            };
          },
          [Symbol.dispose]: () => {
            closed = true;
            disposed++;
          },
        };
      },
    }).serve(node);

    t.after(() => node.close());

    await db;
    await waitFor(() => owns(node, "api"));

    assert.equal(calls, 1);
    assert.equal(actions, 1);
    assert.equal(await node.call("api", "ping"), "pong");
    assert.equal(await node.call("api", "ping"), "pong");
    assert.equal(actions, 1);

    (await db).stop();
    await waitFor(() => !owns(node, "api"));

    assert.equal(disposed, 1);
    assert.equal(closed, true);
    assert.equal(actions, 1);

    await defineService(dbOptions).serve(node);
    await waitFor(() => owns(node, "api"));

    assert.equal(calls, 2);
    assert.equal(actions, 2);
    assert.equal(await node.call("api", "ping"), "pong");
    assert.equal(actions, 2);
  });

  test("follows a dependency provided by another node", async (t) => {
    const port = await freePort();
    const hub = new Node({ secret: "test", cluster: "service-remote" });
    const peer = new Node({ secret: "test", cluster: "service-remote" });

    t.after(() => {
      hub.close();
      peer.close();
    });

    await hub.listen({ url: `tcp://127.0.0.1:${port}` });
    await peer.connect({ url: `tcp://127.0.0.1:${port}` });

    const db = await defineService({
      name: "db",
      stateless: () => ({ actions: () => ({ get: () => 1 }) }),
    }).serve(hub);
    const api = await defineService({
      name: "api",
      requires: ["db"],
      stateless: () => ({ actions: () => ({ ping: () => "pong" }) }),
    }).serve(peer);

    await waitFor(() => owns(peer, "api"));

    api.stop();

    assert.equal(api.status, "stopped");
    assert.equal(owns(peer, "api"), false);

    const resumed = await defineService({
      name: "api",
      requires: ["db"],
      stateless: () => ({ actions: () => ({ ping: () => "pong" }) }),
    }).serve(peer);

    await waitFor(() => owns(peer, "api"));

    db.stop();

    await waitFor(() => !owns(peer, "api"));
    assert.equal(resumed.status, "waiting");
  });

  test("stop disposes once and releases only its own registration", async (t) => {
    const node = new Node({ secret: "test", cluster: "service" });
    const disposed: string[] = [];
    const make = (name: string) =>
      defineService({
        name,
        stateless: () => ({
          actions: () => ({ get: () => 1 }),
          [Symbol.dispose]: () => disposed.push(name),
        }),
      }).serve(node);
    const kept = make("kept");
    const dropped = make("dropped");

    t.after(() => node.close());

    await kept;
    await dropped;

    dropped.then((service) => service.stop());
    await waitFor(() => disposed.includes("dropped"));

    assert.equal(owns(node, "dropped"), false);
    assert.equal(owns(node, "kept"), true);
    assert.deepEqual(disposed, ["dropped"]);

    node.close();

    assert.deepEqual(disposed.sort(), ["dropped", "kept"]);
  });

  test("a throwing dispose does not abort the shutdown", async (t) => {
    const node = new Node({ secret: "test", cluster: "service" });
    const errors: unknown[] = [];
    const disposed: string[] = [];

    node.events.on("error", (error) => errors.push(error));

    const make = (name: string, dispose: () => void) =>
      defineService({
        name,
        stateless: () => ({
          actions: () => ({ get: () => 1 }),
          [Symbol.dispose]: dispose,
        }),
      }).serve(node);

    await make("bad", () => {
      throw new Error("boom");
    });
    await make("good", () => {
      disposed.push("good");
    });

    node.close();

    assert.equal(node.isClosed, true);
    assert.deepEqual(disposed, ["good"]);
    assert.equal(errors.length, 1);
    assert.equal((errors[0] as Error).message, "boom");
  });

  test("rejects a closed or draining node, or a taken name", async (t) => {
    const node = new Node({ secret: "test", cluster: "service" });
    const closed = new Node({ secret: "test", cluster: "service" });
    const draining = new Node({ secret: "test", cluster: "service" });
    let duplicated = 0;

    t.after(() => {
      node.close();
      closed.close();
    });

    closed.close();

    await assert.rejects(
      defineService({
        name: "db",
        stateless: () => ({ actions: () => ({ get: () => 1 }) }),
      }).serve(closed),
      (err: SwarmError) => err.code === "CLOSED",
    );

    const closing = draining.close({ drain: 1000 });

    await assert.rejects(
      defineService({
        name: "db",
        stateless: () => ({ actions: () => ({ get: () => 1 }) }),
      }).serve(draining),
      (err: SwarmError) => err.code === "CLOSED",
    );

    await closing;

    await defineService({
      name: "math",
      stateless: () => ({ actions: () => ({ add: () => 1 }) }),
    }).serve(node);

    await assert.rejects(
      defineService({
        name: "math",
        stateless: () => {
          duplicated += 1;
          return { actions: () => ({ add: () => 2 }) };
        },
      }).serve(node),
      (err: SwarmError) => {
        return err.kind === "rejected" && err.code === "SERVICE_DUPLICATE";
      },
    );
    assert.equal(duplicated, 0);
    assert.equal(await node.call("math", "add"), 1);
  });

  test("rejects setup failures and leaves no registration", async (t) => {
    const node = new Node({ secret: "test", cluster: "service" });

    t.after(() => node.close());

    await assert.rejects(
      defineService({
        name: "broken",
        stateless: () => {
          throw new Error("boom");
        },
      }).serve(node),
      (err: SwarmError) => {
        return err.code === "SETUP_FAILED" && err.message === "boom";
      },
    );

    assert.equal(owns(node, "broken"), false);
  });

  test("keeps the retriable flag written by the setup", async (t) => {
    const node = new Node({ secret: "test", cluster: "service" });

    t.after(() => node.close());

    await assert.rejects(
      defineService({
        name: "flaky",
        stateless: () => {
          throw new SwarmError("timeout", "TIMEOUT", "transient", true);
        },
      }).serve(node),
      (err: SwarmError) => {
        return err.code === "TIMEOUT" && err.retriable === true;
      },
    );
  });

  test("the node closing stops the service", async (t) => {
    const node = new Node({ secret: "test", cluster: "service" });
    const db = await defineService({
      name: "db",
      stateless: () => ({ actions: () => ({ get: () => 1 }) }),
    }).serve(node);

    await waitFor(() => db.status === "ready");

    node.close();

    assert.equal(db.status, "stopped");
  });
});
function owns(node: Node, service: string) {
  return node
    .registrations()
    .some(
      (instance) =>
        instance.service === service &&
        instance.nodeId === node.nodeId &&
        instance.meta.phase === "owner",
    );
}

function counterService(reset?: boolean) {
  return defineService({
    name: "counter",
    stateful: ({ node, signal }: SetupOptions) => ({
      state: reset ? () => 0 : (previous) => previous ?? 0,
      actions: ({ state }) => ({
        add: (_ctx: CallContext, delta: number) =>
          state.update((n) => n + delta),
        value: (_ctx: CallContext) => state.get(),
      }),
    }),
  });
}

function workerService() {
  return defineService({
    name: "worker",
      stateless: ({ node }) => ({
        actions: () => ({
          id: (_ctx: CallContext) => node.nodeId,
        echo: (_ctx: CallContext, value: number) => value,
      }),
    }),
  });
}

function bareFeedNode(
  options: {
    receive?: (input: unknown) => void;
    watch?: (handler: (event: unknown) => void) => void;
    call?: (
      args: unknown[],
      signal: AbortSignal | undefined,
    ) => Promise<unknown>;
    onError?: (error: unknown) => void;
  } = {},
) {
  let rise!: (event: unknown) => void;

  const node = {
    epoch: createEpoch(),
    subscribe: (_topic: string, handler: (input: unknown) => void) => {
      options.receive?.(handler as unknown);
      return () => {};
    },
    watch: (_name: string, handler: (event: unknown) => void) => {
      rise = handler;
      options.watch?.(handler);
      return () => {};
    },
    events: {
      on: () => () => {},
      listenerCount: () => (options.onError === undefined ? 0 : 1),
      emit: (_event: string, error: unknown) => options.onError?.(error),
    },
    call: (
      _name: string,
      _method: string,
      args: unknown[],
      callOptions?: { signal?: AbortSignal },
    ) =>
      (options.call ?? (() => Promise.resolve(null)))(
        args,
        callOptions?.signal,
      ),
  } as unknown as Node;

  const riseOwner = (service: string) =>
    rise({
      type: "up",
      instance: { service, nodeId: "n1", meta: instanceMeta },
    });

  return { node, riseOwner };
}

async function pair(cluster: string, passive?: PassiveMode) {
  const a = new Node({ secret: "test", cluster });
  const b = new Node(
    passive === undefined
      ? { secret: "test", cluster }
      : { secret: "test", cluster, passive },
  );
  const addr = `tcp://127.0.0.1:${await freePort()}`;

  await a.listen({ url: addr });
  await b.connect({ url: addr });

  return { a, b };
}

describe("defineService", () => {
  const connect = async (cluster: string) => {
    const first = new Node({ secret: "test", cluster });
    const addr = `tcp://127.0.0.1:${await freePort()}`;

    await first.listen({ url: addr });

    await new Promise((resolve) => setTimeout(resolve, 2));

    const second = new Node({ secret: "test", cluster });

    await second.connect({ url: addr });

    return { first, second };
  };

  test("passes the node and serve input to the plan setup", async (t) => {
    const node = new Node({ secret: "test", cluster: "serve-input" });
    const factories: Node[] = [];

    t.after(() => node.close());

    const seeded = defineService({
      name: "seeded",
      stateful: ({ node, signal }: SetupOptions, seed: number) => {
        const initial = (source: Node, seed: number) => {
          factories.push(source);
          return { count: seed };
        };

        return {
          state: (previous: { count: number } | undefined) => previous ?? initial(node, seed),
          actions: ({ state }) => ({
            value: (_ctx: CallContext) => state.get().count,
          }),
        };
      },
    });
    const tagged = defineService({
      name: "tagged",
      stateless: ({ node, signal }: SetupOptions, tag: string) => ({
        actions: () => ({ tag: (_ctx: CallContext) => tag }),
      }),
    });

    await seeded.serve(node, 42);
    await tagged.serve(node, "worker-7");

    const view = seeded.follow(node);

    const state = await view.ready();

    assert.equal(factories.length, 1);
    assert.equal(factories[0], node);
    assert.equal(state.get().count, 42);
    assert.equal(await node.call("seeded", "value"), 42);
    assert.equal(await node.call("tagged", "tag"), "worker-7");
  });

  test("shares one setup scope between state initialization and actions", async (t) => {
    const node = new Node({ secret: "test", cluster: "setup-scope" });

    t.after(() => node.close());

    let follows = 0;
    let unfollows = 0;
    let aborted = false;
    let disposals = 0;

    const dep = defineService({
      name: "dep",
      stateless: () => ({
        actions: () => ({ ping: () => "pong" }),
      }),
    });

    const tracked = {
      ...dep,
      follow(target: Node, options?: FollowOptions) {
        follows += 1;
        const view = dep.follow(target, options);
        const unfollow = view.unfollow.bind(view);

        view.unfollow = () => {
          unfollows += 1;
          unfollow();
        };

        return view;
      },
    };

    const svc = defineService({
      name: "svc",
      stateful: ({ node, signal }: SetupOptions) => {
        signal.addEventListener("abort", () => {
          aborted = true;
        });

        const view = tracked.follow(node);

        return {
          state: (previous: number | undefined) => previous ?? 0,
          actions: () => ({
            seen: (_ctx: CallContext) => follows,
            hasView: (_ctx: CallContext) => view !== undefined,
          }),
          [Symbol.dispose]: () => {
            view.unfollow();
            disposals += 1;
          },
        };
      },
    });

    const service = await svc.serve(node);

    assert.equal(follows, 1);
    assert.equal(unfollows, 0);
    assert.equal(aborted, false);
    assert.equal(await node.call("svc", "seen"), 1);
    assert.equal(await node.call("svc", "hasView"), true);
    assert.equal(follows, 1);

    service.stop();

    assert.equal(unfollows, 1);
    assert.equal(disposals, 1);
    assert.equal(aborted, true);
  });

  test("rejects ambiguous definitions and disposes failed setup plans", async (t) => {
    const node = new Node({ secret: "test", cluster: "setup-contract" });

    t.after(() => node.close());

    assert.throws(() => defineService({ name: "none" } as never), {
      code: "SETUP_FAILED",
    });
    assert.throws(
      () =>
        defineService({
          name: "both",
          stateful: () => ({ state: () => 0 }),
          stateless: () => ({}),
        } as never),
      { code: "SETUP_FAILED" },
    );

    await defineService({
      name: "stateless-with-undefined",
      stateful: undefined,
      stateless: () => ({
        actions: () => ({ ping: (_ctx: CallContext) => "pong" }),
      }),
    }).serve(node);
    assert.equal(await node.call("stateless-with-undefined", "ping"), "pong");

    let statefulDisposed = 0;
    const badActions = defineService({
      name: "bad-actions",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: () => {
          throw new Error("actions boom");
        },
        [Symbol.dispose]: () => {
          statefulDisposed += 1;
        },
      }),
    });

    await assert.rejects(badActions.serve(node), { code: "SETUP_FAILED" });
    assert.equal(statefulDisposed, 1);
  });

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

    const view = counter.follow(b, {
      onError: (error) => hooks.push(error),
    });

    view.subscribe(() => {});
    view.subscribe(() => {});

    await waitFor(() => hooks.length === 1);

    assert.equal(errors.length, 0);
    assert.equal(hooks.length, 1);
    assert.equal((hooks[0] as SwarmError).code, "NOT_FOUND");

    await counter.serve(a);
    const state = await view.ready();

    assert.equal(state.get(), 0);
    assert.equal(await view.ready(), state);

    const { get } = state;
    assert.equal(get(), 0);

    const value: number = await view.remote().value();

    assert.equal(value, 0);

    state.onChange((change) => seen.push(change.value));

    await view.remote().add(3);
    await waitFor(() => state.get() === 3);

    assert.equal(state.get(), 3);
    assert.equal(get(), 3);
    assert.deepEqual(seen, [3]);

    view.unfollow();

    for (const open of [
      () => view.remote(),
      () => view.remote.to(b.nodeId),
      () => view.remote.all(),
    ]) {
      assert.throws(open, {
        code: "CANCELLED",
        message: "service counter view is closed",
      });
    }

    assert.equal(state.get(), 3);

    serve(a, "broken", {
      $snapshot: () => {
        throw new SwarmError("failed", "FAILED", "boom", false);
      },
    });

    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "broken"),
    );

    const broken = defineService({
      name: "broken",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: () => ({}),
      }),
    });
    const failed = broken.follow(b, {
      onError: (error) => hooks.push(error),
    });

    await waitFor(() => hooks.length === 2);

    assert.equal(errors.length, 1);
    assert.equal(hooks.length, 2);
    assert.equal((hooks[1] as SwarmError).code, "FAILED");
  });

  test("a follower cannot mutate the state it receives", async (t) => {
    const { a, b } = await pair("shared-readonly");
    const items = defineService({
      name: "items",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { count: number; list: number[] } | undefined) => previous ?? ({ count: 0, list: [1, 2] }),
        actions: ({ state }) => ({
          add: (_ctx: CallContext) =>
            state.update((current) => ({
              ...current,
              count: current.count + 1,
            })),
          extensible: (_ctx: CallContext) => Object.isExtensible(state.get()),
        }),
      }),
    });

    t.after(() => {
      a.close();
      b.close();
    });

    await items.serve(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "items"),
    );

    const host = items.follow(a);
    const remote = items.follow(b);

    const localState = await host.ready();
    const remoteState = await remote.ready();

    for (const state of [localState.get(), remoteState.get()]) {
      assert.throws(() => {
        state.count = 9;
      }, /not writable/);
      assert.throws(() => {
        state.list.push(3);
      }, /not writable/);
      assert.throws(() => {
        Object.preventExtensions(state);
      }, /not writable/);
      assert.deepEqual(state, { count: 0, list: [1, 2] });
    }

    assert.equal(await host.remote().extensible(), true);

    await remote.remote().add();
    await waitFor(() => localState.get().count === 1);

    assert.deepEqual(localState.get(), { count: 1, list: [1, 2] });
  });

  test("keeps follower copies of dates and bytes isolated across snapshots", async (t) => {
    const { a, b } = await pair("shared-binary");

    t.after(() => {
      a.close();
      b.close();
    });

    const clock = defineService({
      name: "clock",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { count: number; at: Date; bytes: Uint8Array; buffer: Buffer } | undefined) => previous ?? ({
          count: 0,
          at: new Date(1000),
          bytes: new Uint8Array([1, 2, 3]),
          buffer: Buffer.from([1, 2, 3]),
        }),
        actions: ({ state }) => ({
          bump: (_ctx: CallContext) =>
            state.update((current) => ({
              ...current,
              count: current.count + 1,
            })),
          stamp: (_ctx: CallContext) => state.get().at.getTime(),
          first: (_ctx: CallContext) => state.get().bytes[0],
          buffered: (_ctx: CallContext) => state.get().buffer[0],
        }),
      }),
    });

    await clock.serve(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "clock"),
    );

    const host = clock.follow(a);
    const remote = clock.follow(b);

    for (const view of [host, remote]) {
      const localState = await view.ready();
      const state = localState.get() as {
        count: number;
        at: Date;
        bytes: Uint8Array;
        buffer: Uint8Array;
      };

      state.at.setTime(999);
      state.bytes[0] = 9;
      state.buffer[0] = 9;

      assert.equal(await view.remote().stamp(), 1000);
      assert.equal(await view.remote().first(), 1);
      assert.equal(await view.remote().buffered(), 1);

      const seen: Array<{ at: number; first: number; buffered: number }> = [];

      localState.onChange((change) => {
        const next = localState.get();

        assert.deepEqual(
          change.updated.map(([key]) => key),
          ["count"],
        );
        assert.deepEqual(change.removed, []);
        seen.push({
          at: next.at.getTime(),
          first: next.bytes[0],
          buffered: next.buffer[0],
        });
      });

      await view.remote().bump();
      await waitFor(() => seen.length > 0);

      for (const entry of seen) {
        assert.equal(entry.at, 1000);
        assert.equal(entry.first, 1);
        assert.equal(entry.buffered, 1);
      }
    }
  });

  test("sends only the paths that changed", async (t) => {
    const { a, b } = await pair("shared-delta");
    const frames: Array<Record<string, unknown>> = [];

    t.after(() => {
      a.close();
      b.close();
    });

    const player = defineService({
      name: "player",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { hp: number; team: { id: string; score: number }; inventory: string[] } | undefined) => previous ?? ({
          hp: 100,
          team: { id: "red", score: 0 },
          inventory: ["sword", "shield", "potion"],
        }),
        actions: ({ state }) => ({
          damage: (_ctx: CallContext, amount: number) =>
            state.update((current) => ({
              ...current,
              hp: current.hp - amount,
            })),
        }),
      }),
    });

    await player.serve(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "player"),
    );

    b.subscribe(sharedTopic("player"), (input) => {
      frames.push(input as Record<string, unknown>);
    });

    const view = player.follow(b);

    const state = await view.ready();
    frames.length = 0;

    await view.remote().damage(10);
    await waitFor(() => frames.length > 0);

    assert.equal(frames.length, 1);
    assert.deepEqual(frames[0]!.ops, [["set", ["hp"], 90]]);
    assert.equal(state.get().hp, 90);
  });

  test("reports top-level entry changes to onChange and full state to subscribe", async (t) => {
    const { a, b } = await pair("shared-change");

    t.after(() => {
      a.close();
      b.close();
    });

    const presence = defineService({
      name: "presence",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: Record<string, { session: number }> | undefined) => previous ?? ({}) as Record<string, { session: number }>,
        actions: ({ state }) => ({
          enter: (_ctx: CallContext, id: string, session: number) =>
            state.update((current) => ({ ...current, [id]: { session } })),
          leave: (_ctx: CallContext, id: string) =>
            state.update((current) => {
              const next = { ...current };

              delete next[id];

              return next;
            }),
        }),
      }),
    });

    await presence.serve(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "presence"),
    );

    const view = presence.follow(b);
    const state = await view.ready();
    const changes: StateChange<Record<string, { session: number }>>[] = [];
    const full: string[] = [];

    view.subscribe((next) => full.push(Object.keys(next).sort().join(",")));
    state.onChange((change) => changes.push(change));
    full.length = 0;

    await view.remote().enter("p1", 1);
    await waitFor(() => changes.length === 1);

    assert.deepEqual(
      changes[0]!.updated.map(([id]) => id),
      ["p1"],
    );
    assert.deepEqual(changes[0]!.updated[0]![1], { session: 1 });
    assert.equal(changes[0]!.updated[0]![2], undefined);
    assert.deepEqual(changes[0]!.removed, []);
    assert.deepEqual(Object.keys(changes[0]!).sort(), ["removed", "updated"]);
    assert.throws(() => {
      changes[0]!.updated[0]![1].session = 9;
    }, TypeError);

    await view.remote().enter("p2", 1);
    await waitFor(() => changes.length === 2);

    await view.remote().enter("p2", 2);
    await waitFor(() => changes.length === 3);

    assert.deepEqual(
      changes[1]!.updated.map(([id]) => id),
      ["p2"],
    );
    assert.deepEqual(
      changes[2]!.updated.map(([id]) => id),
      ["p2"],
    );
    assert.deepEqual(changes[2]!.updated[0]![1], { session: 2 });
    assert.deepEqual(changes[2]!.updated[0]![2], { session: 1 });
    assert.deepEqual(changes[2]!.removed, []);
    assert.throws(() => {
      changes[2]!.updated[0]![2]!.session = 9;
    }, TypeError);

    await view.remote().leave("p1");
    await waitFor(() => changes.length === 4);

    assert.deepEqual(changes[3]!.updated, []);
    assert.deepEqual(changes[3]!.removed, [["p1", { session: 1 }]]);
    assert.throws(() => {
      changes[3]!.removed[0]![1].session = 9;
    }, TypeError);
    assert.deepEqual(Object.keys(state.get()).sort(), ["p2"]);
    assert.deepEqual(full, ["p1", "p1,p2", "p1,p2", "p2"]);

    view.unfollow();

    const numeric: StateChange<Record<number, { session: number }>> = {
      updated: [["1", { session: 1 }, undefined]],
      removed: [["2", { session: 1 }]],
    };

    void numeric;
  });

  test("reports a full value change for array state", async (t) => {
    const { a, b } = await pair("shared-array-change");

    t.after(() => {
      a.close();
      b.close();
    });

    const ledger = defineService({
      name: "ledger",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number[] | undefined) => previous ?? [] as number[],
        actions: ({ state }) => ({
          append: (_ctx: CallContext, n: number) =>
            state.update((list) => [...list, n]),
        }),
      }),
    });

    await ledger.serve(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "ledger"),
    );

    const view = ledger.follow(b);
    const state = await view.ready();
    const changes: StateChange<number[]>[] = [];

    state.onChange((change) => changes.push(change));

    await view.remote().append(1);
    await waitFor(() => changes.length === 1);

    assert.deepEqual(Object.keys(changes[0]!).sort(), ["previous", "value"]);
    assert.deepEqual(changes[0]!.value, [1]);
    assert.throws(() => {
      (changes[0]!.value as number[]).push(2);
    }, TypeError);

    await view.remote().append(2);
    await waitFor(() => changes.length === 2);

    assert.deepEqual(changes[1]!.value, [1, 2]);
    assert.deepEqual(changes[1]!.previous, [1]);
    assert.throws(() => {
      (changes[1]!.previous as number[]).push(3);
    }, TypeError);

    view.unfollow();
  });

  test("applies array growth, shrinking, and element replacement", async (t) => {
    const { a, b } = await pair("shared-delta-array");
    const frames: Array<Record<string, unknown>> = [];

    t.after(() => {
      a.close();
      b.close();
    });

    const bag = defineService({
      name: "bag",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { items: string[] } | undefined) => previous ?? ({ items: ["sword", "shield"] }),
        actions: ({ state }) => ({
          add: (_ctx: CallContext, item: string) =>
            state.update((current) => ({
              ...current,
              items: [...current.items, item],
            })),
          drop: (_ctx: CallContext) =>
            state.update((current) => ({
              ...current,
              items: current.items.slice(0, -1),
            })),
          swap: (_ctx: CallContext, index: number, item: string) =>
            state.update((current) => ({
              ...current,
              items: current.items.map((value, at) =>
                at === index ? item : value,
              ),
            })),
        }),
      }),
    });

    await bag.serve(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "bag"),
    );

    b.subscribe(sharedTopic("bag"), (input) => {
      frames.push(input as Record<string, unknown>);
    });

    const view = bag.follow(b);

    const state = await view.ready();
    frames.length = 0;

    await view.remote().add("potion");
    await waitFor(() => frames.length === 1);
    assert.deepEqual(frames[0]!.ops, [["push", ["items"], ["potion"]]]);
    assert.deepEqual(state.get().items, ["sword", "shield", "potion"]);

    await view.remote().swap(0, "axe");
    await waitFor(() => frames.length === 2);
    assert.deepEqual(frames[1]!.ops, [["set", ["items", 0], "axe"]]);
    assert.deepEqual(state.get().items, ["axe", "shield", "potion"]);

    await view.remote().drop();
    await waitFor(() => frames.length === 3);
    assert.deepEqual(frames[2]!.ops, [["cut", ["items"], 2]]);
    assert.deepEqual(state.get().items, ["axe", "shield"]);
  });

  test("reapplies a full snapshot when a delta is missed", async (t) => {
    const { a, b } = await pair("shared-delta-gap");

    t.after(() => {
      a.close();
      b.close();
    });

    const player = defineService({
      name: "gap",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { hp: number } | undefined) => previous ?? ({ hp: 100 }),
        actions: ({ state }) => ({
          damage: (_ctx: CallContext, amount: number) =>
            state.update((current) => ({
              ...current,
              hp: current.hp - amount,
            })),
        }),
      }),
    });

    await player.serve(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "gap"),
    );

    const view = player.follow(b);

    const state = await view.ready();

    await view.remote().damage(10);
    await waitFor(() => state.get().hp === 90);

    let changes = 0;

    state.onChange(() => (changes += 1));

    a.publish(sharedTopic("gap"), {
      version: Date.now() + 60_000,
      since: -1,
      ops: [["set", ["hp"], 1]],
    });

    await new Promise<void>((resolve) => setTimeout(resolve, 100));

    assert.equal(state.get().hp, 90);
    assert.equal(changes, 0);
  });

  test("keeps the previous frame intact while applying a delta", async (t) => {
    const node = new Node({ secret: "test", cluster: "shared-delta-frame" });

    t.after(() => node.close());

    const player = defineService({
      name: "frame",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { hp: number; team: { id: string } } | undefined) => previous ?? ({ hp: 100, team: { id: "red" } }),
        actions: ({ state }) => ({
          damage: (_ctx: CallContext, amount: number) =>
            state.update((current) => ({
              ...current,
              hp: current.hp - amount,
            })),
        }),
      }),
    });

    await player.serve(node);

    const view = player.follow(node);

    const state = await view.ready();

    const first = state.get();

    assert.equal(first.hp, 100);

    await view.remote().damage(10);
    await waitFor(() => state.get().hp === 90);

    assert.equal(first.hp, 100);
    assert.notEqual(first, state.get());
  });

  test("reads a frozen state through a follower view", async (t) => {
    const { a, b } = await pair("shared-frozen");

    t.after(() => {
      a.close();
      b.close();
    });

    const frozen = defineService({
      name: "frozen",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { count: number; nested: { a: number }; list: number[] } | undefined) =>
          previous ??
          (Object.freeze({
            count: 0,
            nested: Object.freeze({ a: 1 }),
            list: Object.freeze([1, 2, 3]),
          }) as { count: number; nested: { a: number }; list: number[] }),
        actions: ({ state }) => ({
          add: (_ctx: CallContext) =>
            state.update((current) => ({
              ...current,
              count: current.count + 1,
            })),
          read: (_ctx: CallContext) => state.get().nested.a,
        }),
      }),
    });

    await frozen.serve(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "frozen"),
    );

    const host = frozen.follow(a);
    const remote = frozen.follow(b);

    const hostState = await host.ready();
    const remoteState = await remote.ready();

    for (const localState of [hostState, remoteState]) {
      const state = localState.get() as {
        count: number;
        nested: { a: number };
        list: number[];
      };

      assert.equal(state.nested.a, 1);
      assert.deepEqual([...state.list], [1, 2, 3]);
      assert.throws(() => {
        state.nested.a = 9;
      }, /not writable/);
      assert.throws(() => {
        state.list.push(4);
      }, /not writable/);
    }

    await remote.remote().add();
    await waitFor(
      () => hostState.get().count === 1 && remoteState.get().count === 1,
    );

    assert.equal(await host.remote().read(), 1);
    assert.deepEqual(hostState.get(), {
      count: 1,
      nested: { a: 1 },
      list: [1, 2, 3],
    });
  });

  test("a frozen state keeps the shape a decoder produces", async (t) => {
    const { a, b } = await pair("shared-frozen-shape");

    t.after(() => {
      a.close();
      b.close();
    });

    const hidden: Record<string, unknown> = { shown: 1 };

    Object.defineProperty(hidden, "secret", { value: 2, enumerable: false });

    const shaped = defineService({
      name: "shaped",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { at: { value: number }; hidden: Record<string, unknown> } | undefined) =>
          previous ??
          (Object.freeze({
            at: Object.freeze({
              get value() {
                return 7;
              },
            }),
            hidden: Object.freeze(hidden),
          }) as { at: { value: number }; hidden: Record<string, unknown> }),
        actions: ({ state }) => ({
          read: (_ctx: CallContext) => state.get().at.value,
        }),
      }),
    });

    await shaped.serve(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "shaped"),
    );

    const host = shaped.follow(a);
    const remote = shaped.follow(b);

    for (const localState of [await host.ready(), await remote.ready()]) {
      const state = localState.get() as {
        at: { value: number };
        hidden: Record<string, unknown>;
      };

      assert.deepEqual(Object.getOwnPropertyNames(state.hidden), ["shown"]);
      assert.equal(state.at.value, 7);
    }

    assert.equal(await host.remote().read(), 7);
  });

  test("an owner writes state through the service", async (t) => {
    const node = new Node({ secret: "test", cluster: "shared-owner" });

    t.after(() => node.close());

    const player = defineService({
      name: "player",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { hp: number } | undefined) => previous ?? ({ hp: 100 }),
        actions: ({ state }) => {
          const initial = state.get().hp;

          return {
            initial: (_ctx: CallContext) => initial,
          };
        },
      }),
    });

    const service = await player.serve(node);

    const view = player.follow(node);

    const state = await view.ready();

    assert.equal(await view.remote().initial(), 100);

    service.state.update((current) => ({ hp: current.hp - 1 }));

    assert.equal(service.state.get().hp, 99);
    await waitFor(() => state.get().hp === 99);

    const stale = service.state;

    node.close();

    assert.throws(() => service.state, /not the state owner/);
    assert.throws(() => stale.get(), /not the state owner/);
    assert.throws(() => stale.set({ hp: 1 }), /not the state owner/);
  });

  test("rejects an attach it cannot complete", async (t) => {
    const node = new Node({ secret: "test", cluster: "shared-attach" });
    const closed = new Node({
      secret: "test",
      cluster: "shared-attach-closed",
    });
    const draining = new Node({
      secret: "test",
      cluster: "shared-attach-draining",
    });
    const leaf = new Node({
      secret: "test",
      cluster: "shared-attach-leaf",
      passive: "leaf",
    });

    t.after(() => {
      node.close();
      closed.close();
      draining.close();
      leaf.close();
    });

    closed.close();

    const pending = draining.close({ drain: 50 });

    const player = defineService({
      name: "player",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { hp: number } | undefined) => previous ?? ({ hp: 100 }),
        actions: () => ({}),
      }),
    });

    await assert.rejects(player.serve(draining), {
      code: "CLOSED",
      message: "node is draining",
    });

    await pending;

    await assert.rejects(player.serve(closed), {
      code: "CLOSED",
      message: "node is closed",
    });

    const registrations = node.registrations.bind(node);
    let fullScans = 0;
    node.registrations = (service?: string) => {
      if (service === undefined) {
        fullScans += 1;
      }
      return registrations(service);
    };

    const service = await player.serve(node);

    await assert.rejects(player.serve(node), {
      code: "SERVICE_DUPLICATE",
    });

    assert.equal(fullScans, 0);
    assert.equal(service.status, "ready");
    assert.equal(service.state.get().hp, 100);

    await assert.rejects(player.serve(leaf), {
      code: "STATEFUL_ON_LEAF",
      message: "stateful service player cannot attach to a leaf node",
    });

    const stateless = await defineService({
      name: "leaf-worker",
      stateless: () => ({
        actions: () => ({ id: () => "leaf" }),
      }),
    }).serve(leaf);

    assert.equal(stateless.status, "ready");
  });

  test("rejects a stateful follow on a leaf node", async (t) => {
    const leaf = new Node({
      secret: "test",
      cluster: "shared-follow-leaf",
      passive: "leaf",
    });
    const node = new Node({
      secret: "test",
      cluster: "shared-follow-leaf-normal",
    });

    t.after(() => {
      leaf.close();
      node.close();
    });

    const stateful = defineService({
      name: "counter",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: () => ({}),
      }),
    });
    const stateless = defineService({
      name: "worker",
      stateless: () => ({
        actions: () => ({ id: () => "leaf" }),
      }),
    });

    assert.throws(() => stateful.follow(leaf), {
      code: "STATEFUL_ON_LEAF",
      message: "stateful service counter cannot be followed on a leaf node",
    });

    assert.doesNotThrow(() => stateful.follow(node));
    assert.doesNotThrow(() => stateless.follow(leaf));

    await stateless.serve(leaf);
    const view = stateless.follow(leaf);

    await view.ready({ timeout: 500 });

    assert.equal(await view.remote({ timeout: 500 }).id(), "leaf");
  });

  test("rejects a state that cannot be encoded", async (t) => {
    const node = new Node({ secret: "test", cluster: "shared-encode" });

    t.after(() => node.close());

    const bad = defineService({
      name: "bad",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { map: Map<string, number> } | undefined) => previous ?? ({ map: new Map([["a", 1]]) }),
        actions: () => ({}),
      }),
    });

    await assert.rejects(
      bad.serve(node),
      (error: SwarmError) =>
        error.code === "ENVELOPE_INVALID" &&
        error.message === "maps and sets cannot be encoded",
    );

    assert.equal(
      node.registrations().some((instance) => instance.service === "bad"),
      false,
    );

    const good = defineService({
      name: "good",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { count: number; extra?: unknown } | undefined) => previous ?? ({ count: 0 }) as { count: number; extra?: unknown },
        actions: ({ state }) => ({
          broken: () =>
            state.update((current) => ({ ...current, extra: new Map() })),
          nested: () =>
            state.update((current) => ({
              ...current,
              extra: { inner: new Map() },
            })),
          add: () => state.update((current) => ({ count: current.count + 1 })),
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });

    await good.serve(node);

    const view = good.follow(node);

    const state = await view.ready();

    await assert.rejects(
      view.remote().broken(),
      (error: SwarmError) => error.code === "ENVELOPE_INVALID",
    );

    await assert.rejects(
      view.remote().nested(),
      (error: SwarmError) => error.code === "ENVELOPE_INVALID",
    );

    assert.deepEqual(await view.remote().value(), { count: 0 });

    await view.remote().add();

    assert.equal(state.get().count, 1);
  });

  test("skips a write that does not replace the state", async (t) => {
    const { a, b } = await pair("shared-no-diff");
    const frames: Array<Record<string, unknown>> = [];

    t.after(() => {
      a.close();
      b.close();
    });

    const player = defineService({
      name: "no-diff",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { count: number; list: number[] } | undefined) => previous ?? ({ count: 0, list: [1, 2] }),
        actions: ({ state }) => ({
          noop: (_ctx: CallContext) => state.update((current) => current),
          replace: (_ctx: CallContext) => state.set(state.get()),
          copy: (_ctx: CallContext) => state.set({ ...state.get() }),
        }),
      }),
    });

    await player.serve(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "no-diff"),
    );

    b.subscribe(sharedTopic("no-diff"), (input) => {
      frames.push(input as Record<string, unknown>);
    });

    const owner = player.follow(a);
    const follower = player.follow(b);

    const ownerState = await owner.ready();
    const followerState = await follower.ready();
    frames.length = 0;

    let ownerChanges = 0;
    let followerChanges = 0;

    ownerState.onChange(() => (ownerChanges += 1));
    followerState.onChange(() => (followerChanges += 1));

    await owner.remote().noop();
    await owner.remote().replace();
    await follower.remote().copy();
    await new Promise((resolve) => setTimeout(resolve, 50));

    assert.equal(ownerChanges, 0);
    assert.equal(followerChanges, 0);
    assert.equal(frames.length, 0);
    assert.deepEqual(ownerState.get(), { count: 0, list: [1, 2] });
    assert.deepEqual(followerState.get(), { count: 0, list: [1, 2] });
  });

  test("does not follow a value the owner mutated in place", async (t) => {
    const { a, b } = await pair("shared-in-place");
    const frames: Array<Record<string, unknown>> = [];

    t.after(() => {
      a.close();
      b.close();
    });

    const player = defineService({
      name: "in-place",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { list: number[]; count: number } | undefined) => previous ?? ({ list: [1, 2], count: 0 }),
        actions: ({ state }) => ({
          grow: (_ctx: CallContext) => {
            const current = state.get();
            current.list.push(3);
            state.set({ ...current });
          },
          mixed: (_ctx: CallContext) => {
            const current = state.get();
            current.list.push(4);
            state.set({ ...current, count: 1 });
          },
        }),
      }),
    });

    const service = await player.serve(a);

    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "in-place"),
    );

    b.subscribe(sharedTopic("in-place"), (input) => {
      frames.push(input as Record<string, unknown>);
    });

    const view = player.follow(b);

    const state = await view.ready();
    frames.length = 0;

    await view.remote().grow();
    await new Promise((resolve) => setTimeout(resolve, 50));

    assert.equal(frames.length, 0);
    assert.deepEqual(state.get(), { list: [1, 2], count: 0 });
    assert.deepEqual(service.state.get(), { list: [1, 2, 3], count: 0 });

    await view.remote().mixed();
    await new Promise((resolve) => setTimeout(resolve, 50));

    assert.equal(frames.length, 1);
    assert.deepEqual(frames[0]!.ops, [["set", ["count"], 1]]);
    assert.deepEqual(state.get(), { list: [1, 2], count: 1 });
    assert.deepEqual(service.state.get(), { list: [1, 2, 3, 4], count: 1 });
  });

  test("a throwing onChange reports to node events and keeps delivering", async (t) => {
    const { a, b } = await pair("shared-onchange");
    const counter = counterService();
    const errors: Error[] = [];
    const seen: number[] = [];

    t.after(() => {
      a.close();
      b.close();
    });

    b.events.on("error", (error) => errors.push(error));

    await counter.serve(a);

    const view = counter.follow(b);

    const state = await view.ready();

    state.onChange(() => {
      throw new Error("boom-change");
    });
    state.onChange((change) => seen.push(change.value));

    await view.remote().add(3);
    await waitFor(() => seen.length === 1);

    assert.equal(state.get(), 3);
    assert.deepEqual(seen, [3]);
    assert.deepEqual(
      errors.map((error) => error.message),
      ["boom-change"],
    );
  });

  test("a throwing onChange during pull reports to node events", async (t) => {
    const { a, b } = await pair("shared-pull");
    const errors: Error[] = [];

    t.after(() => {
      a.close();
      b.close();
    });

    b.events.on("error", (error) => errors.push(error));

    serve(a, "manual", { $snapshot: () => ({ version: 1, value: 5 }) });

    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "manual"),
    );

    const manual = defineService({
      name: "manual",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: () => ({}),
      }),
    });
    const view = manual.follow(b);

    view.subscribe(() => {
      throw new Error("boom-pull");
    });

    await waitFor(() => errors.length === 1);

    const state = await view.ready();
    assert.equal(state.get(), 5);
    assert.deepEqual(
      errors.map((error) => error.message),
      ["boom-pull"],
    );
  });

  test("a throwing follow onError reports to node events", async (t) => {
    const { a, b } = await pair("shared-onerror");
    const errors: Error[] = [];

    t.after(() => {
      a.close();
      b.close();
    });

    b.events.on("error", (error) => errors.push(error));

    serve(a, "broken", {
      $snapshot: () => {
        throw new SwarmError("failed", "FAILED", "boom", false);
      },
    });

    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "broken"),
    );

    const broken = defineService({
      name: "broken",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: () => ({}),
      }),
    });

    broken.follow(b, {
      onError: () => {
        throw new Error("boom-onError");
      },
    });

    await waitFor(() => errors.length === 2);

    assert.deepEqual(
      errors.map((error) => error.message),
      ["boom", "boom-onError"],
    );
  });

  test("serves state and actions initialized asynchronously", async (t) => {
    const { a, b } = await pair("shared-async");
    const counter = defineService({
      name: "counter",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: async (previous: number | undefined) => {
          await new Promise<void>((resolve) => setTimeout(resolve, 10));
          return previous ?? 7;
        },
        actions: async ({ state }) => ({
          add: (_ctx: CallContext, delta: number) =>
            state.update((n) => n + delta),
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });
    const plain = defineService({
      name: "plain-async",
      stateless: () => ({
        actions: async () => ({ ping: async () => "pong" }),
      }),
    });
    const lazy = defineService({
      name: "lazy-thenable",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 3,
        actions: () =>
          ({
            then(
              resolve: (m: { value: (_ctx: CallContext) => number }) => void,
            ) {
              resolve({ value: (_ctx: CallContext) => 7 });
            },
          }) as unknown as { value: (_ctx: CallContext) => number },
      }),
    });

    t.after(() => {
      a.close();
      b.close();
    });

    await counter.serve(a);
    await plain.serve(a);
    await lazy.serve(a);
    await waitFor(() =>
      b
        .registrations()
        .some((instance) => instance.service === "lazy-thenable"),
    );

    const view = counter.follow(b);

    const state = await view.ready();

    assert.equal(state.get(), 7);
    assert.equal(await view.remote().value(), 7);

    await view.remote().add(3);
    await waitFor(() => state.get() === 10);

    assert.equal(state.get(), 10);
    assert.equal(await plain.follow(b).remote().ping(), "pong");

    const lazyView = lazy.follow(b);

    const lazyState = await lazyView.ready();

    assert.equal(lazyState.get(), 3);
    assert.equal(await lazyView.remote().value(), 7);
  });

  test("calls every stateless instance and types each result", async (t) => {
    const { a, b } = await pair("shared-all");
    const worker = workerService();

    t.after(() => {
      a.close();
      b.close();
    });

    await worker.serve(a);
    await worker.serve(b);
    await waitFor(
      () =>
        a.info().services.filter((instance) => instance.service === "worker")
          .length === 2,
    );

    const results: CallResult<number>[] = await worker
      .follow(a)
      .remote.all()
      .echo(4);
    const values: number[] = results.flatMap((result) =>
      result.ok ? [result.value] : [],
    );

    assert.equal(results.length, 2);
    assert.deepEqual(values, [4, 4]);

    const ids = (await worker.follow(a).remote.all().id()).flatMap((result) =>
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

    await worker.serve(a);
    await worker.serve(b);
    await waitFor(
      () =>
        a.info().services.filter((instance) => instance.service === "worker")
          .length === 2,
    );

    assert.equal(await worker.follow(a).remote.to(b.nodeId).id(), b.nodeId);
    assert.equal(await worker.follow(a).remote.to(a.nodeId).id(), a.nodeId);

    await assert.rejects(
      worker.follow(a).remote.to("missing").id(),
      (error: SwarmError) => error.code === "NOT_FOUND",
    );
  });

  test("elects one writer and hands over state when it closes", async (t) => {
    const scenarios: Array<{
      cluster: string;
      reset?: boolean;
      expected: number;
      passive?: PassiveMode;
    }> = [
      { cluster: "shared-owner", expected: 5 },
      { cluster: "shared-owner-reset", reset: true, expected: 0 },
      {
        cluster: "shared-owner-ghost",
        expected: 5,
        passive: "ghost",
      },
    ];

    for (const scenario of scenarios) {
      const { a, b } = await pair(scenario.cluster, scenario.passive);

      t.after(() => {
        a.close();
        b.close();
      });

      if (scenario.passive !== undefined) {
        assert.equal(a.passive, false);
        assert.equal(b.passive, scenario.passive);
      }

      const counter = counterService(scenario.reset);

      await counter.serve(a);
      await counter.serve(b);

      await waitFor(() => owns(a, "counter") !== owns(b, "counter"));

      const owner = owns(a, "counter") ? a : b;
      const standby = owner === a ? b : a;
      const view = counter.follow(standby);

      const state = await view.ready();

      assert.equal(state.get(), 0);

      await view.remote.to(owner.nodeId).add(5);
      await waitFor(() => state.get() === 5);

      owner.close();
      await waitFor(() => owns(standby, "counter"), 3000);

      assert.equal(await view.remote().value(), scenario.expected);

      await view.remote().add(1);

      assert.equal(await view.remote().value(), scenario.expected + 1);
    }
  });

  test("rebuilds the state after losing the election during setup", async (t) => {
    const { a, b } = await pair("shared-owner-late-setup");

    t.after(() => {
      a.close();
      b.close();
    });

    const [first, second] = [a, b].sort(
      (x, y) => x.startup - y.startup || x.nodeId.localeCompare(y.nodeId),
    );

    let release!: () => void;
    let disposed = 0;
    const pending = new Promise<void>((resolve) => {
      release = resolve;
    });

    const loserOwners: string[] = [];
    second.watch("worker", (event) => {
      if (
        event.type === "up" &&
        event.instance.meta.phase === "owner" &&
        event.instance.nodeId === second.nodeId
      ) {
        loserOwners.push(event.instance.nodeId);
      }
    });

    const slow = defineService({
      name: "worker",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: async (previous: number | undefined) => {
          await pending;
          return previous ?? 0;
        },
        actions: ({ state }) => ({
          value: (_ctx: CallContext) => state.get(),
          bump: (_ctx: CallContext) => state.set(state.get() + 1),
        }),
        [Symbol.dispose]: () => {
          disposed += 1;
        },
      }),
    });
    const fast = defineService({
      name: "worker",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: ({ state }) => ({
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });

    void slow.serve(second);

    const winner = await fast.serve(first);

    await waitFor(() => owns(first, "worker"));
    await waitFor(() =>
      second
        .registrations()
        .some(
          (instance) =>
            instance.service === "worker" &&
            instance.nodeId === first.nodeId &&
            instance.meta.phase === "owner",
        ),
    );
    await new Promise((resolve) => setTimeout(resolve, 20));

    release();
    await new Promise((resolve) => setTimeout(resolve, 50));

    assert.equal(owns(second, "worker"), false);
    assert.deepEqual(
      loserOwners,
      [],
      "a setup that finishes after losing the election must not register",
    );
    assert.equal(disposed, 1);

    const view = slow.follow(first);

    winner.stop();
    await waitFor(() => owns(second, "worker"), 3000);
    const state = await view.ready();

    await second.call("worker", "bump");

    assert.equal(await second.call("worker", "value"), 1);
    await waitFor(() => state.get() === 1);
  });

  test("disposes a setup that finishes after the node closed", async (t) => {
    for (const stateful of [true, false]) {
      const node = new Node({
        secret: "test",
        cluster: `service-setup-close-${stateful ? "stateful" : "stateless"}`,
      });
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let disposed = 0;
      let bound = 0;
      let actions = 0;

      t.after(() => node.close());

      let started: Promise<{ readonly status: string }>;

      if (stateful) {
        started = defineService({
          name: "worker",
          stateful: ({ node, signal }: SetupOptions) => ({
            state: async (previous: number | undefined) => {
              await gate;

              return previous ?? 0;
            },
            actions: () => {
              actions += 1;

              return {
                value: (_ctx: CallContext) => 0,
              };
            },
            [Symbol.dispose]() {
              disposed += 1;

              if (this !== undefined) {
                bound += 1;
              }
            },
          }),
        }).serve(node);
      } else {
        started = defineService({
          name: "worker",
          stateless: async () => {
            await gate;

            return {
              actions: () => {
                actions += 1;

                return { value: (_ctx: CallContext) => 0 };
              },
              [Symbol.dispose]() {
                disposed += 1;

                if (this !== undefined) {
                  bound += 1;
                }
              },
            };
          },
        }).serve(node);
      }

      await waitFor(() =>
        node.registrations().some((instance) => instance.service === "worker"),
      );

      node.close();
      release();

      const service = await started;

      assert.equal(disposed, 1);
      assert.equal(bound, 1);
      assert.equal(actions, 0);
      assert.equal(service.status, "stopped");
      assert.equal(owns(node, "worker"), false);
    }
  });

  test("does not report a stateless setup that throws after the node closed", async (t) => {
    const node = new Node({
      secret: "test",
      cluster: "service-stateless-setup-throw",
    });
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const errors: SwarmError[] = [];

    node.events.on("error", (error) => errors.push(error as SwarmError));

    const started = defineService({
      name: "worker",
      stateless: async () => {
        await gate;
        throw new Error("late failure");
      },
    }).serve(node);

    await waitFor(() =>
      node.registrations().some((instance) => instance.service === "worker"),
    );

    node.close();
    release();
    await started;

    assert.deepEqual(errors, [], "a setup after close must not be reported");
  });

  test("discards a setup whose dependency flapped while it was in flight", async (t) => {
    for (const gateAt of ["state", "actions"] as const) {
      const node = new Node({
        secret: "test",
        cluster: `service-setup-flap-${gateAt}`,
      });

      t.after(() => node.close());

      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let builds = 0;
      const errors: SwarmError[] = [];

      node.events.on("error", (error) => errors.push(error as SwarmError));

      serve(node, "dep", { ping: () => "pong" });

      const service = await defineService({
        name: "worker",
        requires: ["dep"],
        stateful: () => ({
          state: async (previous: number | undefined) => {
            const build = ++builds;

            if (gateAt === "state" && build === 2) {
              await gate;
            }

            return previous ?? build;
          },
          actions: async ({ state }) => {
            if (gateAt === "actions" && builds > 1) {
              await gate;
            }

            return { value: (_ctx: CallContext) => state.get() };
          },
        }),
      }).serve(node);

      assert.equal(await node.call("worker", "value"), 1);

      unregister(node, "dep");
      await new Promise((resolve) => setTimeout(resolve, 10));
      serve(node, "dep", { ping: () => "pong" });
      await waitFor(() => builds === 2);

      unregister(node, "dep");
      await new Promise((resolve) => setTimeout(resolve, 10));
      serve(node, "dep", { ping: () => "pong" });
      await new Promise((resolve) => setTimeout(resolve, 10));

      release();
      await waitFor(() => owns(node, "worker"), 3000);

      assert.equal(await node.call("worker", "value"), 3);
      assert.equal(errors.length, 0);
      assert.equal(service.status, "ready");
    }
  });

  test("does not report a setup that throws while its dependency flaps", async (t) => {
    const node = new Node({
      secret: "test",
      cluster: "service-setup-report-per-flap",
    });
    const tick = () => new Promise((resolve) => setTimeout(resolve, 10));

    t.after(() => node.close());

    const errors: SwarmError[] = [];
    const releases: Array<() => void> = [];
    let builds = 0;

    node.events.on("error", (error) => errors.push(error as SwarmError));

    serve(node, "dep", { ping: () => "pong" });

    const service = await defineService({
      name: "worker",
      requires: ["dep"],
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => {
          builds += 1;

          return previous ?? builds;
        },
        actions: async ({ state }) => {
          if (builds % 2 === 0) {
            await new Promise<void>((resolve) => releases.push(resolve));

            throw new Error("engine down");
          }

          return { value: (_ctx: CallContext) => state.get() };
        },
      }),
    }).serve(node);

    const flap = async (expected: number) => {
      unregister(node, "dep");
      await tick();
      serve(node, "dep", { ping: () => "pong" });
      await waitFor(() => releases.length === 1);
      unregister(node, "dep");
      await tick();
      serve(node, "dep", { ping: () => "pong" });
      await tick();
      releases.shift()?.();
      await waitFor(() => builds === expected, 3000);
    };

    await flap(3);
    await flap(5);

    assert.equal(errors.length, 0);
    assert.equal(service.status, "ready");
    assert.equal(await node.call("worker", "value"), 5);
  });

  test("hands over to the next candidate when restoring the state throws", async (t) => {
    const nodes = [0, 1, 2].map(
      () => new Node({ secret: "test", cluster: "shared-owner-throws" }),
    );
    const ranked = [...nodes].sort(
      (x, y) => x.startup - y.startup || x.nodeId.localeCompare(y.nodeId),
    );
    const failing = ranked[1];
    let disposed = 0;

    const defs = ranked.map((node) =>
      defineService({
        name: "counter",
        stateful: ({ node, signal }: SetupOptions) => ({
          state: (previous: number | undefined) => {
            if (node === failing) {
              throw new Error("initial boom");
            }

            return previous ?? 0;
          },
          actions: ({ state }) => ({
            value: (_ctx: CallContext) => state.get(),
          }),
          [Symbol.dispose]: () => {
            disposed += 1;
          },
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

    await nodes[0].listen({ url: first });
    await nodes[1].listen({ url: second });
    await nodes[1].connect({ url: first });
    await nodes[2].connect({ url: first });
    await nodes[2].connect({ url: second });

    const errors: Error[] = [];

    for (const node of nodes) {
      node.events.on("error", (error) => errors.push(error));
    }

    const services = [await defs[0].serve(ranked[0])];

    await Promise.all(
      ranked.slice(1).map((node) => node.waitFor("counter", { timeout: 2000 })),
    );

    services.push(await defs[1].serve(ranked[1]));
    services.push(await defs[2].serve(ranked[2]));

    await waitFor(() => owns(ranked[0], "counter"));
    assert.equal(errors.length, 0);

    services[0].stop();

    await waitFor(() => errors.length === 1, 3000);

    assert.equal(errors.length, 1);
    assert.equal(errors[0].message, "initial boom");
    assert.equal(disposed, 2);
    assert.equal(services[1].status, "stopped");
    assert.equal(await defs[2].follow(ranked[2]).remote().value(), 0);
  });

  test("waits for an owner that is still setting up", async (t) => {
    const { a, b } = await pair("shared-wait-owner");

    t.after(() => {
      a.close();
      b.close();
    });

    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });

    const slow = defineService({
      name: "slow",
      stateless: () => ({
        actions: async () => {
          await gate;

          return { ping: () => "pong" };
        },
      }),
    });

    const serving = slow.serve(a);

    await waitFor(() =>
      b
        .registrations()
        .some(
          (instance) =>
            instance.service === "slow" && instance.meta.phase === "candidate",
        ),
    );

    const pending = b.call("slow", "ping");

    release();

    await serving;

    assert.equal(await pending, "pong");
  });

  test("resets above a snapshot whose version is ahead of the clock", async (t) => {
    const { a, b } = await pair("shared-reset-version");
    const counter = counterService(true);
    const topic = sharedTopic("counter");

    t.after(() => {
      a.close();
      b.close();
    });

    await counter.serve(a);
    await counter.serve(b);

    await waitFor(() => owns(a, "counter") !== owns(b, "counter"));

    const owner = owns(a, "counter") ? a : b;
    const standby = owner === a ? b : a;
    const view = counter.follow(standby);

    const state = await view.ready();

    owner.publish(topic, { version: Date.now() + 60_000, value: 5 });
    await waitFor(() => state.get() === 5);

    owner.close();
    await waitFor(() => owns(standby, "counter"), 3000);

    assert.equal(await view.remote().value(), 0);

    await waitFor(() => state.get() === 0);
  });

  test("steps down when a better instance appears", async (t) => {
    const { a, b } = await pair("shared-stepdown");

    t.after(() => {
      a.close();
      b.close();
    });

    const counter = counterService();

    await counter.serve(a);
    await waitFor(() => owns(a, "counter"));

    serve(
      b,
      "counter",
      { value: () => 0 },
      {
        stateful: true,
        startup: 0,
        phase: "owner",
      },
    );
    await waitFor(() => !owns(a, "counter"), 3000);

    assert.equal(owns(a, "counter"), false);
    assert.equal(
      a.info().services.filter((instance) => instance.service === "counter")
        .length,
      2,
    );
  });

  test("registers once per phase, and goes down only at retirement", async (t) => {
    const { a, b } = await pair("shared-registration");

    t.after(() => {
      a.close();
      b.close();
    });

    const events: string[] = [];

    a.watch("counter", (event) => {
      if (event.instance.nodeId === a.nodeId) {
        events.push(`${event.type}:${event.instance.meta.phase}`);
      }
    });

    const served = await counterService().serve(a);

    await waitFor(() => served.status === "ready");

    serve(
      b,
      "counter",
      { value: () => 0 },
      {
        stateful: true,
        startup: 0,
        phase: "owner",
      },
    );

    await waitFor(() => served.status === "waiting");
    served.stop();

    const kinds = events.map((event) => event.split(":")[0]);
    const phases = events.map((event) => event.split(":")[1]);

    assert.deepEqual(kinds, ["up", "up", "up", "down"]);
    assert.deepEqual(phases.slice(0, 3), ["candidate", "owner", "candidate"]);
  });

  test("an instance that cannot serve leaves the ranking without blocking the election", async (t) => {
    const { first: a, second: b } = await connect("shared-ranking-cold");

    t.after(() => {
      a.close();
      b.close();
    });

    const blocked = defineService({
      name: "db",
      requires: ["ghost"],
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 1,
        actions: ({ state }) => ({
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });

    await blocked.serve(a);
    await counterService().serve(b);

    const seen = () =>
      a
        .registrations()
        .find(
          (instance) =>
            instance.service === "counter" && instance.meta.phase === "owner",
        );

    await waitFor(() => seen() !== undefined);

    assert.equal(seen()?.nodeId, b.nodeId);
    assert.equal(
      a
        .registrations()
        .some(
          (instance) =>
            instance.service === "db" && instance.nodeId === a.nodeId,
        ),
      false,
    );
  });

  test("an owner that loses its dependency resigns and drops pending updates", async (t) => {
    const { first: a, second: b } = await connect("shared-ranking-live");
    const dep = defineService({
      name: "dep",
      stateless: () => ({
        actions: () => ({ ping: () => "pong" }),
      }),
    });

    t.after(() => {
      a.close();
      b.close();
    });

    let disposed = 0;
    const owner = defineService({
      name: "svc",
      requires: ["dep"],
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: ({ state }) => ({
          add: (_ctx: CallContext, delta: number) =>
            state.update((n) => n + delta),
          poison: (_ctx: CallContext) => {
            state.set(42);
            dependency.stop();
          },
          value: (_ctx: CallContext) => state.get(),
        }),
        [Symbol.dispose]: () => {
          disposed += 1;
        },
      }),
    });

    const rival = defineService({
      name: "svc",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: ({ state }) => ({
          add: (_ctx: CallContext, delta: number) =>
            state.update((n) => n + delta),
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });

    const dependency = await dep.serve(a);
    const served = await owner.serve(a);
    await waitFor(() => owns(a, "svc"));

    for (let i = 0; i < 5; i += 1) {
      await a.call("svc", "add", [1]);
    }

    await waitFor(() =>
      b
        .registrations()
        .some(
          (instance) =>
            instance.service === "svc" &&
            instance.nodeId === a.nodeId &&
            instance.meta.phase === "owner",
        ),
    );

    await rival.serve(b);
    await waitFor(() =>
      b
        .registrations()
        .some(
          (instance) =>
            instance.service === "svc" &&
            instance.nodeId === b.nodeId &&
            instance.meta.phase === "candidate",
        ),
    );

    await a.call("svc", "poison");

    await waitFor(() => owns(b, "svc"));
    assert.equal(owns(b, "svc"), true);
    assert.equal(owns(a, "svc"), false);
    assert.equal(disposed, 1);
    assert.throws(() => served.state.get(), { code: "NOT_OWNER" });
    await waitFor(async () => {
      try {
        return (await b.call("svc", "value")) === 5;
      } catch (failure) {
        if (!isRetriable(failure)) {
          throw failure;
        }

        return false;
      }
    });
  });

  test("keeps the published state when a better instance joins", async (t) => {
    const b = new Node({ secret: "test", cluster: "shared-better-join" });
    const addr = `tcp://127.0.0.1:${await freePort()}`;

    await new Promise((resolve) => setTimeout(resolve, 2));

    const a = new Node({ secret: "test", cluster: "shared-better-join" });

    t.after(() => {
      a.close();
      b.close();
    });

    await a.listen({ url: addr });
    await b.connect({ url: addr });

    assert.ok(b.startup < a.startup);

    let inits = 0;
    let restored: number | undefined;
    const counter = defineService({
      name: "counter",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => {
          inits += 1;
          restored = previous;
          return previous ?? 0;
        },
        actions: ({ state }) => ({
          add: (_ctx: CallContext, delta: number) =>
            state.update((n) => n + delta),
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });

    const view = counter.follow(a);

    await counter.serve(a);
    await waitFor(() => owns(a, "counter"));
    const state = await view.ready();

    for (let i = 0; i < 5; i += 1) {
      await a.call("counter", "add", [1]);
    }

    await waitFor(() => state.get() === 5);
    await b.waitFor("counter", { timeout: 2000 });

    await counter.serve(b);
    await waitFor(() => owns(b, "counter"));
    await waitFor(() => !owns(a, "counter"));

    assert.equal(inits, 2);
    assert.equal(restored, 5);
    assert.equal(state.get(), 5);
    assert.equal(await b.call("counter", "value"), 5);
  });

  test("keeps the follower sequence monotonic across alternating takeovers", async (t) => {
    const cluster = "shared-alternating-takeover";
    const a = new Node({ secret: "test", cluster });
    const addr = `tcp://127.0.0.1:${await freePort()}`;

    await a.listen({ url: addr });

    const spawn = async () => {
      await new Promise((resolve) => setTimeout(resolve, 2));

      const node = new Node({ secret: "test", cluster });

      await node.connect({ url: addr });

      return node;
    };

    const b = await spawn();
    const c = await spawn();
    const f = await spawn();

    t.after(() => {
      a.close();
      b.close();
      c.close();
      f.close();
    });

    const counter = defineService({
      name: "counter",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: ({ state }) => ({
          add: (_ctx: CallContext, delta: number) =>
            state.update((n) => n + delta),
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });

    const follower = counter.follow(f);

    const handles = new Map<Node, { stop(): void }>();

    handles.set(a, await counter.serve(a));
    await waitFor(() => owns(a, "counter"));
    const followerState = await follower.ready();

    for (const node of [b, c]) {
      await node.waitFor("counter", { timeout: 2000 });
      handles.set(node, await counter.serve(node));
    }

    const oneOwnerEverywhere = () => {
      const ids = [a, b, c, f].map((node) =>
        node
          .registrations()
          .filter(
            (instance) =>
              instance.service === "counter" && instance.meta.phase === "owner",
          )
          .map((instance) => instance.nodeId),
      );

      return (
        ids.every((list) => list.length === 1) &&
        new Set(ids.map((list) => list[0])).size === 1
      );
    };

    await waitFor(oneOwnerEverywhere);

    const seen: number[] = [];

    for (let round = 1; round <= 10; round += 1) {
      await a.call("counter", "add", [1]);
      await waitFor(() => followerState.get() === round);

      seen.push(followerState.get());

      const owner = [a, b, c].find((node) => owns(node, "counter"));
      assert.ok(owner !== undefined);

      handles.get(owner)!.stop();

      const rest = [a, b, c].filter((node) => node !== owner);
      await waitFor(() => rest.some((node) => owns(node, "counter")));

      await owner.waitFor("counter", { timeout: 2000 });
      handles.set(owner, await counter.serve(owner));

      await waitFor(oneOwnerEverywhere);
      await waitFor(async () => {
        try {
          return (await f.call("counter", "value")) === round;
        } catch (failure) {
          if (!isRetriable(failure)) {
            throw failure;
          }

          return false;
        }
      });
    }

    assert.deepEqual(seen, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
  });

  test("keeps the candidate alive when the prime snapshot fetch fails", async (t) => {
    const { a, b } = await pair("shared-prime-failure");

    t.after(() => {
      a.close();
      b.close();
    });

    const failures: unknown[] = [];
    b.events.on("error", (error) => failures.push(error));

    const db = defineService({
      name: "db",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { v: number } | undefined) => previous ?? ({ v: 1 }),
        actions: ({ state }) => ({
          value: (_ctx: CallContext) => state.get().v,
        }),
      }),
    });

    await db.serve(a);
    await waitFor(() => owns(a, "db"));
    await waitFor(() =>
      b
        .registrations()
        .some(
          (instance) =>
            instance.service === "db" && instance.meta.phase === "owner",
        ),
    );

    const originalCall = b.call.bind(b);
    b.call = ((...args: Parameters<typeof b.call>) => {
      if (args[1] === "$snapshot") {
        return Promise.reject(
          new SwarmError("timeout", "TIMEOUT", "prime fetch failed", false),
        );
      }

      return originalCall(...args);
    }) as typeof b.call;

    await db.serve(b);

    await waitFor(() => failures.length > 0);
    assert.equal(
      failures.some(
        (error) => error instanceof SwarmError && error.code === "TIMEOUT",
      ),
      true,
    );
    assert.equal(owns(b, "db"), false);

    await a.close();

    await waitFor(() => owns(b, "db"));
    assert.equal(await b.call("db", "value"), 1);
  });

  test("keeps a standby from initializing the state", async (t) => {
    const { a, b } = await pair("shared-candidate");

    t.after(() => {
      a.close();
      b.close();
    });

    let inits = 0;
    let restores = 0;
    let setups = 0;
    let actions = 0;
    let disposals = 0;
    const counter = defineService({
      name: "counter",
      stateful: ({ node, signal }: SetupOptions) => {
        setups += 1;

        return {
          state: (previous: number | undefined) => {
            inits += 1;
            restores += 1;
            return previous ?? 0;
          },
          actions: ({ state }) => {
            actions += 1;

            return {
              add: (_ctx: CallContext, delta: number) =>
                state.update((n) => n + delta),
              value: (_ctx: CallContext) => state.get(),
            };
          },
          [Symbol.dispose]: () => {
            disposals += 1;
          },
        };
      },
    });

    await counter.serve(a);
    await waitFor(() => owns(a, "counter"));

    await waitFor(() =>
      b.registrations().some((instance) => instance.nodeId === a.nodeId),
    );

    await counter.serve(b);
    await waitFor(() => owns(a, "counter") !== owns(b, "counter"));

    assert.equal(inits, 1);
    assert.equal(restores, 1);
    assert.equal(setups, 1);
    assert.equal(actions, 1);
    assert.equal(await a.call("counter", "value"), 0);
    assert.equal(await a.call("counter", "value"), 0);
    assert.equal(actions, 1);

    a.close();
    await waitFor(() => owns(b, "counter"));

    assert.equal(inits, 2);
    assert.equal(restores, 2);
    assert.equal(setups, 2);
    assert.equal(actions, 2);
    assert.equal(disposals, 1);
    assert.equal(await b.call("counter", "value"), 0);
    assert.equal(actions, 2);
  });

  test("rechecks when ownership changes while an evaluation is in flight", async (t) => {
    const node = new Node({ secret: "test", cluster: "service-recheck" });
    const counter = counterService();

    t.after(() => node.close());

    await counter.serve(node);
    assert.equal(owns(node, "counter"), true);

    const registry = (node as unknown as { registry: Registry }).registry;
    const remote = {};
    const rival = {
      stateful: true,
      startup: Number.MAX_SAFE_INTEGER,
      phase: "owner" as const,
    };

    registry.assert(remote, "counter", "rival-node", rival);
    registry.retract(remote, "counter", "rival-node");

    await waitFor(() => owns(node, "counter"));
  });

  test("republishes the winner's state once it is left alone", async (t) => {
    const { a, b } = await pair("shared-assert");

    t.after(() => {
      a.close();
      b.close();
    });

    const counter = counterService();
    const servedA = await counter.serve(a);
    const servedB = await counter.serve(b);

    await waitFor(() => owns(a, "counter") !== owns(b, "counter"));

    const owner = owns(a, "counter") ? a : b;
    const standby = owner === a ? b : a;
    let publishes = 0;

    (owner === a ? servedB : servedA).stop();

    owner.subscribe(sharedTopic("counter"), () => {
      publishes++;
    });

    standby.register(
      "counter",
      {},
      {
        stateful: true,
        startup: Number.MAX_SAFE_INTEGER,
        phase: "owner",
      },
    );
    await waitFor(() => !owns(owner, "counter"));

    assert.equal(publishes, 0);

    unregister(standby, "counter");
    await waitFor(() => owns(owner, "counter"));
    await waitFor(() => publishes > 0);

    assert.ok(publishes >= 1);
  });

  test("fails ready when the node closes before a snapshot arrives", async (t) => {
    const node = new Node({ secret: "test", cluster: "ready-close" });
    node.events.on("error", () => {});
    t.after(() => node.close());

    const view = counterService().follow(node);

    node.close();

    await assert.rejects(view.ready(), {
      code: "CANCELLED",
      message: "cancelled",
    });
  });

  test("ready waits for an instance when the feed holds a stale value", async (t) => {
    const node = new Node({ secret: "test", cluster: "ready-stale" });
    node.events.on("error", () => {});
    t.after(() => node.close());

    const counter = counterService();
    const owner = await counter.serve(node);

    const first = counter.follow(node);
    const firstState = await first.ready();
    assert.equal(firstState.get(), 0);

    owner.stop();
    await waitFor(() => !owns(node, "counter"));

    const view = counter.follow(node);

    let settled = false;
    void view.ready().then(() => {
      settled = true;
    });
    await new Promise<void>((resolve) => setTimeout(resolve, 5));
    assert.equal(settled, false);

    await counter.serve(node);
    await view.ready();
    assert.equal(settled, true);
  });

  test("ready times out before a snapshot arrives", async (t) => {
    const node = new Node({ secret: "test", cluster: "ready-timeout" });
    node.events.on("error", () => {});
    t.after(() => node.close());

    const originalWatch = node.watch.bind(node);
    let open = 0;

    node.watch = ((...args: Parameters<typeof node.watch>) => {
      open++;

      const unsubscribe = originalWatch(...args);

      return () => {
        open--;
        unsubscribe();
      };
    }) as typeof node.watch;

    const view = counterService().follow(node);

    await assert.rejects(
      view.ready({ timeout: 20 }),
      (error: SwarmError) =>
        error instanceof SwarmError && error.code === "TIMEOUT",
    );

    assert.equal(open, 1);

    const pending = new AbortController();

    for (let i = 0; i < 2; i++) {
      await assert.rejects(
        view.ready({ timeout: 20, signal: pending.signal }),
        (error: SwarmError) =>
          error instanceof SwarmError && error.code === "TIMEOUT",
      );
      assert.equal(getEventListeners(pending.signal, "abort").length, 0);
    }

    await assert.rejects(
      view.ready({ timeout: -1 }),
      (error: SwarmError) =>
        error instanceof SwarmError && error.code === "INVALID_TIMEOUT",
    );

    const controller = new AbortController();
    controller.abort();

    await assert.rejects(
      view.ready({ signal: controller.signal }),
      (error: SwarmError) =>
        error instanceof SwarmError && error.code === "CANCELLED",
    );

    serve(node, "counter", { $snapshot: () => new Promise(() => {}) });

    await assert.rejects(
      Promise.race([
        view.ready({ timeout: 20 }),
        new Promise((resolve, reject) =>
          setTimeout(() => reject(new Error("still waiting")), 100),
        ),
      ]),
      (error: SwarmError) =>
        error instanceof SwarmError && error.code === "TIMEOUT",
    );

    const waiting = view.ready();
    let state = "pending";

    void waiting.then(
      () => {
        state = "ready";
      },
      () => {
        state = "settled";
      },
    );

    await new Promise<void>((resolve) => setTimeout(resolve, 5));
    assert.equal(state, "pending");

    view.unfollow();

    await assert.rejects(
      Promise.race([
        waiting,
        new Promise((resolve, reject) =>
          setTimeout(() => reject(new Error("still waiting")), 100),
        ),
      ]),
      (error: SwarmError) =>
        error instanceof SwarmError && error.code === "CANCELLED",
    );

    assert.equal(state, "settled");
    assert.equal(open, 0);
  });

  test("subscribe streams state from a view", async (t) => {
    const { a, b } = await pair("shared-subscribe");
    const counter = counterService();
    const seen: number[] = [];

    t.after(() => {
      a.close();
      b.close();
    });

    const view = counter.follow(b);
    const unsubscribe = view.subscribe((next) => seen.push(next));

    assert.equal(typeof unsubscribe, "function");
    assert.deepEqual(seen, []);

    await counter.serve(a);
    await waitFor(() => seen.length === 1);
    const state = await view.ready();
    assert.equal(state.get(), 0);

    const replayed: number[] = [];
    const remotes: unknown[] = [];
    const unsubscribeReplay = view.subscribe((next, remote) => {
      replayed.push(next);
      remotes.push(remote);
    });

    assert.deepEqual(replayed, [0]);
    assert.equal(remotes[0], view.remote);

    await view.remote().add(3);
    await waitFor(() => seen.length === 2);

    unsubscribe();
    unsubscribeReplay();

    await view.remote().add(4);
    assert.deepEqual(seen, [0, 3]);
    assert.deepEqual(replayed, [0, 3]);

    unsubscribe();

    const after: number[] = [];

    view.subscribe((next) => after.push(next));
    assert.deepEqual(after, [7]);

    view.unfollow();

    await b.call("counter", "add", [1]);
    assert.equal(await b.call("counter", "value"), 8);
    assert.deepEqual(after, [7]);
    assert.equal(state.get(), 7);

    assert.throws(() => view.subscribe(() => {}), {
      code: "CANCELLED",
      message: "service counter view is closed",
    });
  });

  test("shares one feed between followers and releases it with the last view", async (t) => {
    const { a, b } = await pair("shared-feed");
    const counter = counterService();

    t.after(() => {
      a.close();
      b.close();
    });

    await counter.serve(a);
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

    const views = [] as Array<ReturnType<typeof counter.follow>>;

    const subscribed: number[] = [];
    const watcher = counter.follow(b);

    await watcher.ready();

    const unsubscribe = watcher.subscribe((next) => subscribed.push(next));

    for (let i = 0; i < 100; i++) {
      views.push(counter.follow(b));
    }

    assert.equal(pulls, 1);
    assert.equal(watches, 2);
    assert.equal(subscriptions, 1);
    assert.deepEqual(subscribed, [0]);

    const last = views.at(-1)!;

    for (const view of views.slice(0, -1)) {
      view.unfollow();
    }

    await last.remote().add(2);
    await waitFor(() => subscribed.length === 2);

    last.unfollow();

    assert.deepEqual(subscribed, [0, 2]);
    unsubscribe();
    watcher.unfollow();

    const fresh = counter.follow(b);

    await fresh.ready();

    assert.equal(pulls, 2);
    assert.equal(watches, 4);
    assert.equal(subscriptions, 2);
  });

  test("keeps the last known state across follow cycles", async (t) => {
    const { a, b } = await pair("follow-cache");
    const counter = counterService();

    t.after(() => {
      a.close();
      b.close();
    });

    await counter.serve(a);

    const first = counter.follow(b);
    const firstState = await first.ready();

    await first.remote().add(3);
    await waitFor(() => firstState.get() === 3);

    first.unfollow();

    const second = counter.follow(b);
    const seen: number[] = [];

    second.subscribe((state) => seen.push(state));
    assert.deepEqual(seen, [3]);

    const secondState = await second.ready();
    assert.equal(secondState.get(), 3);
    assert.equal(await second.remote().value(), 3);

    second.unfollow();
  });

  test("shadows the snapshot action, and serves a stateless service for calls only", async (t) => {
    const node = new Node({ secret: "test", cluster: "shared-guard" });

    t.after(() => node.close());

    const plain = defineService({
      name: "plain",
      stateless: () => ({
        actions: () => ({ ping: () => "pong" }),
      }),
    });

    const shadowed = defineService({
      name: "shadowed-snapshot",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: () => ({ $snapshot: () => 0 }),
      }),
    });

    await shadowed.serve(node);
    await waitFor(() => owns(node, "shadowed-snapshot"));

    const frame = await node.call("shadowed-snapshot", snapshotMethod);

    assert.equal(isSnapshot(frame), true);
    assert.equal(isSnapshot(frame) && frame.value, 0);

    const shadowedView = shadowed.follow(node);

    const shadowedState = await shadowedView.ready();

    assert.equal(shadowedState.get(), 0);

    for (const name of ["subscribe", "remote", "call", "callTo", "callAll"]) {
      const service = defineService({
        name: `open-${name}`,
        stateless: () => ({
          actions: () => ({ [name]: () => name }),
        }),
      });

      await service.serve(node);
      assert.equal(await service.follow(node).remote()[name](), name);
    }

    const view = plain.follow(node);

    assert.equal("subscribe" in view, false);

    let settled = false;
    void view.ready().then(() => {
      settled = true;
    });
    await new Promise<void>((resolve) => setTimeout(resolve, 5));
    assert.equal(settled, false);

    await plain.serve(node);
    await view.ready();
    assert.equal(settled, true);

    const controller = new AbortController();
    controller.abort();

    const proxy = view.remote();
    assert.equal(await proxy, proxy);
    assert.equal(Reflect.get(proxy, Symbol.toStringTag), undefined);
    assert.equal(await proxy.ping(), "pong");

    await assert.rejects(
      view.remote({ signal: controller.signal }).ping(),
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

    await counter.serve(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "counter"),
    );

    const view = counter.follow(b);
    const state = await view.ready();

    b.publish(topic, { version: 1, value: 9 });
    await new Promise<void>((resolve) => setTimeout(resolve, 20));

    assert.equal(state.get(), 0);

    b.publish(topic, { version: Date.now() + 10_000, value: 7 });
    await waitFor(() => state.get() === 7);

    assert.equal(state.get(), 7);
  });

  test("pulls again when a gap lands while a pull is in flight", async () => {
    let receive!: (input: unknown) => void;
    let rise!: (event: {
      type: "up" | "down";
      instance: { service: string; nodeId: string; meta: typeof instanceMeta };
    }) => void;
    let answer!: (value: unknown) => void;
    const calls: unknown[][] = [];

    const node = {
      epoch: createEpoch(),
      subscribe: (_topic: string, handler: (input: unknown) => void) => {
        receive = handler;
        return () => {};
      },
      watch: (_name: string, handler: typeof rise) => {
        rise = handler;
        return () => {};
      },
      events: {
        on: () => () => {},
        listenerCount: () => 0,
        emit: () => {},
      },
      call: (_name: string, _method: string, args: unknown[]) => {
        calls.push(args);

        return new Promise((resolve) => {
          answer = resolve;
        });
      },
    } as unknown as Node;

    const feed = createFeed<{ v: number }>(node, "gap-pull", "$swarm:gap-pull");
    feed.start();

    receive({ version: 1, value: { v: 1 } });
    rise({
      type: "up",
      instance: { service: "gap-pull", nodeId: "n1", meta: instanceMeta },
    });
    await new Promise<void>((resolve) => setImmediate(resolve));

    assert.deepEqual(calls, [[1]]);

    receive({ version: 3, since: 2, ops: [["set", ["v"], 2]] });
    answer({ version: 3, since: 1, ops: [["set", ["v"], 3]] });
    await new Promise<void>((resolve) => setImmediate(resolve));

    assert.equal(calls.length, 2);
    assert.deepEqual(calls[1], [null]);

    answer({ version: 3, value: { v: 3 } });
    await new Promise<void>((resolve) => setImmediate(resolve));

    assert.equal(feed.value?.v, 3);
    feed.dispose();
  });

  test("rotates the pull signal across a stop and a fresh start", () => {
    const signals: Array<AbortSignal | undefined> = [];
    const { node, riseOwner } = bareFeedNode({
      call: (_args, signal) => {
        signals.push(signal);
        return new Promise(() => {});
      },
    });

    const feed = createFeed(node, "cycle", "$swarm:cycle");

    feed.start();
    riseOwner("cycle");

    assert.equal(signals.length, 1);
    assert.equal(signals[0]?.aborted, false);

    feed.stop();

    assert.equal(signals[0]?.aborted, true, "stop cancels the old pull");

    feed.start();
    riseOwner("cycle");

    assert.equal(signals.length, 2, "the new cycle must pull on its own");
    assert.equal(
      signals[1]?.aborted,
      false,
      "the new cycle needs a live signal",
    );

    feed.dispose();
  });

  test("ignores a stopped cycle's gap and pull outcomes", async () => {
    const settles: Array<{
      resolve: (value: unknown) => void;
      reject: (error: unknown) => void;
    }> = [];
    const errors: unknown[] = [];
    const { node, riseOwner } = bareFeedNode({
      call: () =>
        new Promise((resolve, reject) => {
          settles.push({ resolve, reject });
        }),
      onError: (error) => errors.push(error),
    });

    const feed = createFeed<{ v: number }>(node, "cycle", "$swarm:cycle");

    feed.start();
    riseOwner("cycle");

    assert.equal(settles.length, 1);

    feed.apply({ version: 3, since: 99, ops: [] });

    feed.stop();
    feed.start();
    riseOwner("cycle");

    assert.equal(settles.length, 2);

    settles[0].resolve({ version: 5, value: { v: 5 } });

    await new Promise<void>((resolve) => setImmediate(resolve));

    assert.equal(
      settles.length,
      2,
      "the gap belonged to the stopped cycle and must not re-pull",
    );
    assert.deepEqual(feed.value, undefined, "a stale frame must not land");
    assert.equal(feed.hasValue, false);

    feed.stop();
    feed.start();
    riseOwner("cycle");

    assert.equal(settles.length, 3);

    settles[1].reject(new Error("cancelled by stop"));

    await new Promise<void>((resolve) => setImmediate(resolve));

    assert.deepEqual(errors, [], "a cancelled pull must not report");

    settles[2].resolve({ version: 6, value: { v: 6 } });

    await new Promise<void>((resolve) => setImmediate(resolve));

    const landed = feed.value as { v: number } | undefined;

    assert.equal(landed?.v, 6, "the live cycle still accepts its frame");

    feed.dispose();
  });

  test("reports no previous value on the first frame", () => {
    let receive!: (input: unknown) => void;
    const { node } = bareFeedNode({
      receive: (handler) => {
        receive = handler as (input: unknown) => void;
      },
    });

    const feed = createFeed<{ v: number }>(
      node,
      "first-frame",
      "$swarm:first-frame",
    );
    const objectChanges: StateChange<{ v: number }>[] = [];

    feed.start();
    feed.views.add({
      value: undefined,
      handlers: new Set<(change: StateChange<{ v: number }>) => void>([
        (change) => objectChanges.push(change),
      ]),
    });

    receive({ version: 1, value: { v: 1 } });
    receive({ version: 2, value: { v: 2 } });

    assert.deepEqual(objectChanges[0]!.updated, [["v", 1, undefined]]);
    assert.deepEqual(objectChanges[1]!.updated, [["v", 2, 1]]);

    feed.stop();

    const valueFeed = createFeed<number[]>(
      node,
      "first-frame-value",
      "$swarm:first-frame-value",
    );
    const valueChanges: StateChange<number[]>[] = [];

    valueFeed.start();
    valueFeed.views.add({
      value: undefined,
      handlers: new Set<(change: StateChange<number[]>) => void>([
        (change) => valueChanges.push(change),
      ]),
    });

    receive({ version: 1, value: [1] });
    receive({ version: 2, value: [1, 2] });

    assert.deepEqual(valueChanges[0]!.previous, undefined);
    assert.deepEqual(valueChanges[1]!.previous, [1]);

    valueFeed.dispose();
  });

  test("derives changes from delta ops and falls back on root replacement", () => {
    let receive!: (input: unknown) => void;
    const { node } = bareFeedNode({
      receive: (handler) => {
        receive = handler as (input: unknown) => void;
      },
    });

    const feed = createFeed<Record<string, { session: number }>>(
      node,
      "delta-ops",
      "$swarm:delta-ops",
    );
    const changes: StateChange<Record<string, { session: number }>>[] = [];

    feed.start();
    feed.views.add({
      value: undefined,
      handlers: new Set<
        (change: StateChange<Record<string, { session: number }>>) => void
      >([(change) => changes.push(change)]),
    });

    receive({
      version: 1,
      value: { a: { session: 1 }, b: { session: 2 }, c: { session: 3 } },
    });
    assert.deepEqual(changes[0]!.updated, [
      ["a", { session: 1 }, undefined],
      ["b", { session: 2 }, undefined],
      ["c", { session: 3 }, undefined],
    ]);

    receive({
      version: 2,
      since: 1,
      ops: [
        ["set", ["b"], { session: 20 }],
        ["del", ["c"]],
        ["set", ["d"], { session: 4 }],
      ],
    });
    assert.deepEqual(changes[1]!.updated, [
      ["b", { session: 20 }, { session: 2 }],
      ["d", { session: 4 }, undefined],
    ]);
    assert.deepEqual(changes[1]!.removed, [["c", { session: 3 }]]);
    assert.throws(() => {
      changes[1]!.updated[0]![2]!.session = 99;
    }, TypeError);

    receive({
      version: 3,
      since: 2,
      ops: [["set", [], { x: { session: 9 }, y: { session: 8 } }]],
    });
    assert.deepEqual(changes[2]!.updated, [
      ["x", { session: 9 }, undefined],
      ["y", { session: 8 }, undefined],
    ]);
    assert.deepEqual(changes[2]!.removed, [
      ["a", { session: 1 }],
      ["b", { session: 20 }],
      ["d", { session: 4 }],
    ]);

    receive({
      version: 4,
      since: 3,
      ops: [["set", [0], { session: 7 }]],
    });
    assert.deepEqual(changes[3]!.updated, [["0", { session: 7 }, undefined]]);

    feed.dispose();
  });

  test("drops frames that arrive while no view holds the feed", () => {
    let receive!: (input: unknown) => void;
    const { node } = bareFeedNode({
      receive: (handler) => {
        receive = handler as (input: unknown) => void;
      },
    });

    const feed = createFeed<{ v: number }>(node, "idle", "$swarm:idle");

    feed.start();

    receive({ version: 1, value: { v: 1 } });

    assert.equal(feed.value?.v, 1);

    feed.stop();

    assert.equal(feed.hasValue, false);
    assert.equal(feed.value?.v, 1);

    receive({ version: 2, value: { v: 2 } });

    assert.equal(feed.hasValue, false);
    assert.equal(feed.value?.v, 1);

    feed.dispose();

    assert.equal(feed.value, undefined);
  });

  test("answers a pull with the smallest frame that fits the caller", async (t) => {
    const { a, b } = await pair("shared-pull");
    const counter = counterService();

    t.after(() => {
      a.close();
      b.close();
    });

    await counter.serve(a);
    await counter.serve(b);

    await waitFor(() => owns(a, "counter") !== owns(b, "counter"));

    const owner = owns(a, "counter") ? a : b;
    const follower = owner === a ? b : a;
    const view = counter.follow(follower);

    const state = await view.ready();
    await view.remote().add(5);
    await waitFor(() => state.get() === 5);

    const full = (await follower.call("counter", snapshotMethod, [null])) as {
      version: number;
      value: number;
    };

    assert.equal(full.value, 5);
    assert.equal(
      await follower.call("counter", snapshotMethod, [full.version]),
      null,
    );

    owner.close();
    await waitFor(() => owns(follower, "counter"), 3000);

    await waitFor(async () => {
      const reply = await follower.call("counter", snapshotMethod, [
        full.version,
      ]);

      return reply === null;
    });
  });

  test("answers a pull with the frame it already published, not a pending write", async (t) => {
    const a = new Node({ secret: "test", cluster: "shared-pending" });

    t.after(() => a.close());

    const probe = defineService({
      name: "probe",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: { list: number[]; count: number } | undefined) => previous ?? ({ list: [] as number[], count: 0 }),
        actions: ({ state }) => ({
          seed: (_ctx: CallContext) => {
            const value = state.get();

            state.set({ ...value, count: 1 });
          },
          dirty: (_ctx: CallContext) => {
            const value = state.get();

            state.set({ ...value, list: [...value.list, 7] });

            return node.call("probe", snapshotMethod, [null]);
          },
        }),
      }),
    });

    await probe.serve(a);
    await a.call("probe", "seed", []);

    const reply = (await a.call("probe", "dirty", [])) as {
      value: { list: number[]; count: number };
    };

    assert.deepEqual(reply.value, { list: [], count: 1 });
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
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: ({ state }) => ({
          burst: (_ctx: CallContext) => {
            state.update((n) => n + 1);
            state.update((n) => n + 1);
            state.update((n) => n + 1);
          },
        }),
      }),
    });

    await counter.serve(a);
    await waitFor(() =>
      b.registrations().some((instance) => instance.service === "counter"),
    );

    const view = counter.follow(b);
    const state = await view.ready();

    state.onChange((change) => seen.push(change.value));

    await counter.follow(a).remote().burst();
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
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: ({ state }) => ({
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });

    const api = defineService({
      name: "api",
      requires: ["worker"],
      stateless: () => ({
        actions: () => ({
          ping: (_ctx: CallContext) => "pong",
        }),
      }),
    });

    const late = defineService({
      name: "late",
      requires: ["worker"],
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: ({ state }) => ({
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });

    t.after(() => {
      a.close();
      b.close();
    });

    const provider = await worker.serve(b);
    await waitFor(() =>
      a.registrations().some((instance) => instance.service === "worker"),
    );

    await counter.serve(a);
    await api.serve(a);

    assert.equal(owns(a, "counter"), true);
    assert.equal(owns(a, "api"), true);

    provider.stop();
    await waitFor(() => !owns(a, "counter") && !owns(a, "api"));

    await late.serve(a);

    assert.equal(owns(a, "late"), false);

    const resumed = await worker.serve(b);
    await waitFor(
      () => owns(a, "counter") && owns(a, "api") && owns(a, "late"),
    );

    assert.equal(await counter.follow(a).remote().value(), 0);
    assert.equal(await api.follow(a).remote().ping(), "pong");
    assert.equal(await late.follow(a).remote().value(), 0);

    const slow = defineService({
      name: "slow",
      requires: ["worker"],
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: async () => {
          await new Promise<void>((resolve) => setTimeout(resolve, 30));

          return { value: (_ctx: CallContext) => 0 };
        },
      }),
    });

    const pending = slow.serve(a);

    await new Promise<void>((resolve) => setTimeout(resolve, 5));
    resumed.stop();
    await pending;

    assert.equal(owns(a, "slow"), false);
  });

  test("recovers the dependency chain after an owner handover", async (t) => {
    const { a, b } = await pair("shared-requires-handover");

    const worker = defineService({
      name: "worker",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: ({ state }) => ({
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });
    const counter = defineService({
      name: "counter",
      requires: ["worker"],
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: ({ state }) => ({
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });
    const api = defineService({
      name: "api",
      requires: ["counter"],
      stateful: ({ node, signal }: SetupOptions) => ({
        state: (previous: number | undefined) => previous ?? 0,
        actions: ({ state }) => ({
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });
    const stateless = defineService({
      name: "stateless",
      requires: ["worker"],
      stateless: () => ({
        actions: () => ({
          ping: (_ctx: CallContext) => "pong",
        }),
      }),
    });

    t.after(() => {
      a.close();
      b.close();
    });

    const onA = await worker.serve(a);
    const onB = await worker.serve(b);

    await waitFor(() => owns(a, "worker") !== owns(b, "worker"));

    const owner = owns(a, "worker") ? a : b;
    const downstream = owner === a ? b : a;
    const remaining = owner === a ? b : a;

    const counterService = await counter.serve(downstream);
    const apiService = await api.serve(downstream);
    const statelessService = await stateless.serve(downstream);
    await waitFor(
      () =>
        owns(downstream, "counter") &&
        owns(downstream, "api") &&
        owns(downstream, "stateless"),
    );

    const flaps = new Set<string>();
    const downs = new Set<string>();

    for (const service of ["counter", "api", "stateless"]) {
      downstream.watch(service, (event) => {
        if (event.type === "up" && event.instance.meta.phase === "candidate") {
          flaps.add(service);
        } else if (event.type === "down") {
          downs.add(service);
        }
      });
    }

    (owner === a ? onA : onB).stop();

    await waitFor(() => owns(remaining, "worker"), 3000);
    assert.equal(counterService.status, "ready");
    assert.equal(apiService.status, "ready");
    assert.equal(statelessService.status, "ready");

    assert.deepEqual([...flaps], []);
    assert.deepEqual([...downs], []);
    assert.equal(owns(downstream, "counter"), true);
    assert.equal(owns(downstream, "api"), true);
    assert.equal(owns(downstream, "stateless"), true);
  });

  test("serves a dependent only after the required state is readable", async (t) => {
    const { a, b } = await pair("shared-cold-start");

    t.after(() => {
      a.close();
      b.close();
    });

    const initial = 7;

    let release!: () => void;
    const pending = new Promise<void>((resolve) => {
      release = resolve;
    });

    const worker = defineService({
      name: "worker",
      stateful: ({ node, signal }: SetupOptions) => ({
        state: async (previous: number | undefined) => {
          await pending;
          return previous ?? initial;
        },
        actions: ({ state }) => ({
          value: (_ctx: CallContext) => state.get(),
        }),
      }),
    });

    const view = worker.follow(a);
    let seen: number | undefined;
    view.subscribe((next) => (seen = next));

    const api = defineService({
      name: "api",
      requires: ["worker"],
      stateless: () => ({
        actions: () => ({
          seen: (_ctx: CallContext) => seen,
        }),
      }),
    });

    await api.serve(a);

    assert.equal(owns(a, "api"), false);

    void worker.serve(b);

    await waitFor(() =>
      a
        .registrations()
        .some(
          (instance) =>
            instance.service === "worker" &&
            instance.nodeId === b.nodeId &&
            instance.meta.phase === "candidate",
        ),
    );
    await Promise.resolve();

    assert.equal(owns(a, "api"), false);

    release();
    await waitFor(() => owns(a, "api"));

    assert.equal(await a.call("api", "seen"), initial);
  });
});
