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
import { describe, test } from "node:test";
import { spawnSync } from "node:child_process";
import { Node } from "./node.ts";
import { createService } from "./service.ts";
import { freePort, waitFor } from "./testutil.ts";
import type { SwarmError } from "./errors.ts";

function registered(node: Node, service: string) {
  return node.registrations().some((instance) => instance.service === service);
}

describe("Service", () => {
  test("registers when it has no dependency", async (t) => {
    const node = new Node({ cluster: "service" });
    const db = createService({
      name: "db",
      setup: ({ node }) => ({
        self: () => node.nodeId,
      }),
    });

    t.after(() => node.close());

    db.attach(node);

    await waitFor(() => db.status === "ready");
    assert.equal(registered(node, "db"), true);
  });

  test("waits for its dependency before registering", async (t) => {
    const node = new Node({ cluster: "service" });
    const api = createService({
      name: "api",
      requires: ["db"],
      setup: () => ({ ping: () => "pong" }),
    });

    t.after(() => node.close());

    api.attach(node);

    assert.equal(api.status, "waiting");
    assert.equal(registered(node, "api"), false);

    const db = createService({ name: "db", setup: () => ({ get: () => 1 }) });

    db.attach(node);

    await waitFor(() => api.status === "ready");
    assert.equal(registered(node, "api"), true);

    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const slow = createService({
      name: "slow",
      requires: ["db"],
      setup: async () => {
        await gate;

        return { ping: () => "pong" };
      },
    });
    const attaching = slow.attach(node);

    await Promise.resolve();

    assert.equal(registered(node, "slow"), false);

    release();
    await attaching;

    assert.equal(slow.status, "ready");
    assert.equal(registered(node, "slow"), true);

    const leaf = new Node({ cluster: "service", passive: "leaf" });
    const edgeCache = createService({
      name: "edge-cache",
      setup: () => ({ get: () => 1 }),
    });
    const edgeApi = createService({
      name: "edge-api",
      requires: ["edge-cache"],
      setup: () => ({ ping: () => "pong" }),
    });

    t.after(() => leaf.close());

    await edgeApi.attach(leaf);

    assert.equal(edgeApi.status, "waiting");

    await edgeCache.attach(leaf);

    await waitFor(() => edgeApi.status === "ready");
    assert.equal(registered(leaf, "edge-api"), true);
  });

  test("unregisters when its dependency disappears and returns", async (t) => {
    const node = new Node({ cluster: "service" });
    const db = createService({ name: "db", setup: () => ({ get: () => 1 }) });
    const api = createService({
      name: "api",
      requires: ["db"],
      setup: () => ({ ping: () => "pong" }),
    });

    t.after(() => node.close());

    db.attach(node);
    api.attach(node);

    await waitFor(() => api.status === "ready");

    db.detach();

    await waitFor(() => api.status === "waiting");
    assert.equal(registered(node, "api"), false);

    db.attach(node);

    await waitFor(() => api.status === "ready");
    assert.equal(registered(node, "api"), true);
  });

  test("runs setup once across dependency flaps", async (t) => {
    const node = new Node({ cluster: "service" });
    let calls = 0;
    let closed = false;

    const db = createService({ name: "db", setup: () => ({ get: () => 1 }) });
    const api = createService({
      name: "api",
      requires: ["db"],
      setup: () => {
        calls++;

        return {
          ping: () => {
            if (closed) {
              throw new Error("closed");
            }

            return "pong";
          },
          [Symbol.dispose]: () => {
            closed = true;
          },
        };
      },
    });

    t.after(() => node.close());

    db.attach(node);
    api.attach(node);

    await waitFor(() => api.status === "ready");

    db.detach();
    await waitFor(() => api.status === "waiting");

    assert.equal(closed, false);

    db.attach(node);
    await waitFor(() => api.status === "ready");

    assert.equal(calls, 1);
    assert.equal(await node.call("api", "ping"), "pong");
  });

  test("runs setup again after detaching and reattaching", async (t) => {
    const node = new Node({ cluster: "service" });
    let calls = 0;
    const db = createService({
      name: "db",
      setup: () => {
        calls += 1;

        return { get: () => 1 };
      },
    });

    t.after(() => node.close());

    db.attach(node);

    await waitFor(() => db.status === "ready");

    db.detach();
    db.attach(node);

    await waitFor(() => db.status === "ready");

    assert.equal(calls, 2);
  });

  test("does not cache setup that finishes after detach", async (t) => {
    const source = new Node({ cluster: "service" });
    const target = new Node({ cluster: "service" });
    let calls = 0;
    let disposed = 0;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const db = createService({
      name: "db",
      setup: async ({ node }) => {
        calls += 1;

        if (calls === 1) {
          await gate;
        }

        return {
          self: () => node.nodeId,
          [Symbol.dispose]: () => {
            disposed += 1;
          },
        };
      },
    });

    t.after(() => {
      source.close();
      target.close();
    });

    const attached: string[] = [];

    db.events.on("attached", (node) => attached.push(node.nodeId));

    const first = db.attach(source);

    await waitFor(() => calls === 1);

    db.detach();
    const second = db.attach(target);
    release();

    await Promise.all([first, second]);

    assert.equal(calls, 2);
    assert.equal(disposed, 1);
    assert.equal(registered(target, "db"), true);
    assert.equal(registered(source, "db"), false);
    assert.deepEqual(attached, [target.nodeId]);
  });

  test("a throwing service event handler crashes the process", () => {
    const script = `
import { createNode } from "./node.ts";
import { createService } from "./service.ts";

const service = createService({
  name: "math",
  setup: () => ({ ping: () => 1 }),
});

service.events.on("attached", () => {
  throw new Error("boom-service");
});

const node = createNode();

await service.attach(node);

setTimeout(() => console.log("survived"), 100);
`;

    const result = spawnSync(
      process.execPath,
      ["--input-type=module", "-e", script],
      {
        cwd: new URL(".", import.meta.url),
        encoding: "utf8",
        timeout: 10000,
      },
    );

    assert.notEqual(result.status, 0);
    assert.equal(result.stdout.includes("survived"), false);
  });

  test("reruns setup when the same node reattaches during setup", async (t) => {
    const node = new Node({ cluster: "service" });
    let calls = 0;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const db = createService({
      name: "db",
      setup: async () => {
        calls += 1;

        const generation = calls;

        if (generation === 1) {
          await gate;
        }

        return { generation: () => generation };
      },
    });

    t.after(() => node.close());

    db.attach(node);

    await waitFor(() => calls === 1);

    db.detach();
    db.attach(node);
    release();

    await waitFor(() => db.status === "ready");

    assert.equal(calls, 2);
    assert.equal(await node.call("db", "generation"), 2);
  });

  test("a stale setup failure does not tear down the next attach", async (t) => {
    const source = new Node({ cluster: "service" });
    const target = new Node({ cluster: "service" });
    const errors: Error[] = [];
    let calls = 0;
    let reject!: (error: Error) => void;
    let entered!: () => void;
    const gate = new Promise<never>((_, fail) => (reject = fail));
    const started = new Promise<void>((resolve) => (entered = resolve));
    const db = createService({
      name: "db",
      setup: async ({ node }) => {
        calls += 1;

        if (calls === 1) {
          entered();
          await gate;
        }

        return { self: () => node.nodeId };
      },
    });

    t.after(() => {
      source.close();
      target.close();
    });

    source.events.on("error", (error) => errors.push(error));
    target.events.on("error", (error) => errors.push(error));

    db.attach(source);

    await started;

    db.detach();
    db.attach(target);
    reject(new Error("stale"));

    await waitFor(() => db.status === "ready");

    assert.equal(calls, 2);
    assert.deepEqual(errors, []);
    assert.equal(registered(target, "db"), true);
    assert.equal(await target.call("db", "self"), target.nodeId);
  });

  test("an unawaited attach failure crashes the process", () => {
    const script = `
import { Node } from "./node.ts";
import { createService } from "./service.ts";

const node = new Node({ cluster: "test" });

createService({
  name: "db",
  setup: () => {
    throw new Error("boom-setup");
  },
}).attach(node);

setTimeout(() => console.log("survived"), 500);
`;

    const result = spawnSync(
      process.execPath,
      ["--input-type=module", "-e", script],
      {
        cwd: new URL(".", import.meta.url),
        encoding: "utf8",
        timeout: 10000,
      },
    );

    assert.notEqual(result.status, 0);
    assert.match(result.stderr, /boom-setup/);
    assert.doesNotMatch(result.stdout, /survived/);
  });

  test("follows a dependency provided by another node", async (t) => {
    const port = await freePort();
    const hub = new Node({ cluster: "service-remote" });
    const peer = new Node({ cluster: "service-remote" });

    t.after(() => {
      hub.close();
      peer.close();
    });

    await hub.listen(`tcp://127.0.0.1:${port}`);
    await peer.connect(`tcp://127.0.0.1:${port}`);

    const db = createService({ name: "db", setup: () => ({ get: () => 1 }) });
    const api = createService({
      name: "api",
      requires: ["db"],
      setup: () => ({ ping: () => "pong" }),
    });

    db.attach(hub);
    api.attach(peer);

    await waitFor(() => api.status === "ready");

    db.detach();

    await waitFor(() => api.status === "waiting");
  });

  test("detach resets the state and releases only its own registration", async (t) => {
    const node = new Node({ cluster: "service" });
    const disposed: string[] = [];
    const seen: string[] = [];
    const make = (name: string) =>
      createService({
        name,
        setup: () => ({
          get: () => 1,
          [Symbol.dispose]: () => disposed.push(name),
        }),
      });
    const db = make("db");
    const taken = make("taken");

    t.after(() => node.close());

    db.events.on("attached", (attached) =>
      seen.push(`${attached.nodeId}:${db.status}`),
    );
    db.events.on("detached", () => seen.push(`detached:${db.status}`));

    await db.attach(node);
    await taken.attach(node);

    assert.equal(db.status, "ready");
    assert.deepEqual(seen, [`${node.nodeId}:ready`]);

    node.register("taken", { get: () => 2 });
    db.detach();
    taken.detach();

    assert.equal(db.status, "idle");
    assert.equal(taken.status, "idle");
    assert.equal(registered(node, "db"), false);
    assert.equal(node.has("taken"), true);
    assert.equal(await node.call("taken", "get"), 2);
    assert.deepEqual(disposed, ["db", "taken"]);
    assert.deepEqual(seen, [`${node.nodeId}:ready`, "detached:idle"]);
  });

  test("disposes the methods it created exactly once", async (t) => {
    const node = new Node({ cluster: "service" });
    const disposed: string[] = [];
    const make = (name: string, requires?: string[]) =>
      createService({
        name,
        requires,
        setup: () => ({
          get: () => 1,
          [Symbol.dispose]: () => {
            disposed.push(name);
          },
        }),
      });
    const kept = make("kept");
    const dropped = make("dropped");
    const dep = make("dep");
    const flapped = make("flapped", ["dep"]);

    t.after(() => node.close());

    await kept.attach(node);
    await dropped.attach(node);
    await dep.attach(node);
    await flapped.attach(node);

    dropped.detach();
    dep.detach();

    await waitFor(() => flapped.status === "waiting");

    assert.deepEqual(disposed, ["dropped", "dep"]);

    node.close();

    assert.deepEqual(disposed.sort(), ["dep", "dropped", "flapped", "kept"]);
  });

  test("a throwing dispose does not abort the shutdown", async () => {
    const node = new Node({ cluster: "service" });
    const errors: unknown[] = [];
    const disposed: string[] = [];

    node.events.on("error", (error) => errors.push(error));

    const make = (name: string, dispose: () => void) =>
      createService({
        name,
        setup: () => ({ get: () => 1, [Symbol.dispose]: dispose }),
      });

    await make("bad", () => {
      throw new Error("boom");
    }).attach(node);
    await make("good", () => {
      disposed.push("good");
    }).attach(node);

    node.close();

    assert.equal(node.isClosed, true);
    assert.deepEqual(disposed, ["good"]);
    assert.equal(errors.length, 1);
    assert.equal((errors[0] as Error).message, "boom");
  });

  test("reattaching does not reuse providers from the previous node", async (t) => {
    const source = new Node({ cluster: "service" });
    const target = new Node({ cluster: "service" });
    const db = createService({ name: "db", setup: () => ({ get: () => 1 }) });
    const api = createService({
      name: "api",
      requires: ["db"],
      setup: () => ({ ping: () => "pong" }),
    });

    t.after(() => {
      source.close();
      target.close();
    });

    db.attach(source);
    api.attach(source);

    await waitFor(() => api.status === "ready");

    api.detach();
    db.detach();
    api.attach(target);

    await Promise.resolve();

    assert.equal(api.status, "waiting");
    assert.equal(registered(target, "api"), false);
  });

  test("closing during setup leaves the service idle", async (t) => {
    const node = new Node({ cluster: "service" });
    let release!: () => void;
    let entered!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const started = new Promise<void>((resolve) => (entered = resolve));
    const service = createService({
      name: "math",
      setup: async () => {
        entered();
        await gate;

        return {
          add: (_ctx, a: number, b: number) => a + b,
        };
      },
    });

    t.after(() => node.close());

    service.attach(node);

    await started;

    node.close();
    release();

    await Promise.resolve();

    assert.equal(service.status, "idle");
  });

  test("rejects attach to a closed or draining node, a taken name, or twice", async (t) => {
    const node = new Node({ cluster: "service" });
    const closed = new Node({ cluster: "service" });
    const draining = new Node({ cluster: "service" });
    let duplicated = 0;
    const db = createService({
      name: "db",
      requires: ["cache"],
      setup: () => ({ get: () => 1 }),
    });
    const first = createService({
      name: "math",
      setup: () => ({ add: () => 1 }),
    });
    const second = createService({
      name: "math",
      setup: () => {
        duplicated += 1;
        return { add: () => 2 };
      },
    });

    t.after(() => {
      node.close();
      closed.close();
    });

    closed.close();

    await assert.rejects(
      db.attach(closed),
      (err: SwarmError) => err.code === "CLOSED",
    );
    assert.equal(db.status, "idle");

    const closing = draining.close({ drain: 1000 });

    await assert.rejects(
      db.attach(draining),
      (err: SwarmError) => err.code === "CLOSED",
    );
    assert.equal(db.node, undefined);
    assert.equal(db.status, "idle");

    await closing;

    await first.attach(node);

    await assert.rejects(
      first.attach(node),
      (err: SwarmError) => err.code === "SERVICE_ATTACHED",
    );

    await assert.rejects(second.attach(node), (err: SwarmError) => {
      return err.kind === "rejected" && err.code === "SERVICE_DUPLICATE";
    });
    assert.equal(duplicated, 0);
    assert.equal(second.status, "idle");
    assert.equal(await node.call("math", "add"), 1);
  });

  test("rejects attach when setup fails", async (t) => {
    const node = new Node({ cluster: "service" });
    const broken = createService({
      name: "broken",
      setup: () => {
        throw new Error("boom");
      },
    });

    t.after(() => node.close());

    await assert.rejects(broken.attach(node), (err: SwarmError) => {
      return err.code === "SETUP_FAILED" && err.message === "boom";
    });

    assert.equal(broken.status, "idle");
    assert.equal(registered(node, "broken"), false);
  });

  test("reports a setup failure that happens after attach", async (t) => {
    const node = new Node({ cluster: "service" });
    const api = createService({
      name: "api",
      requires: ["db"],
      setup: () => {
        throw new Error("boom");
      },
    });

    t.after(() => node.close());

    const raised = new Promise<Error>((resolve) =>
      node.events.once("error", resolve),
    );

    await api.attach(node);

    node.register("db", { get: () => 1 });

    const err = (await raised) as SwarmError;

    assert.equal(err.code, "SETUP_FAILED");
    assert.equal(err.message, "boom");
    assert.equal(api.status, "idle");
  });

  test("closing the node resets the service", async (t) => {
    const node = new Node({ cluster: "service" });
    const db = createService({ name: "db", setup: () => ({ get: () => 1 }) });

    db.attach(node);

    await waitFor(() => db.status === "ready");

    node.close();

    assert.equal(db.status, "idle");
  });
});
