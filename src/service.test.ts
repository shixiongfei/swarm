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
import { Node } from "./node.ts";
import { createService } from "./service.ts";
import { freePort, instanceMeta, serve, waitFor } from "./testutil.ts";
import type { SwarmError } from "./errors.ts";

function registered(node: Node, service: string) {
  return node
    .registrations()
    .some(
      (instance) =>
        instance.service === service &&
        instance.nodeId === node.nodeId &&
        instance.meta.phase === "owner",
    );
}

describe("Service", () => {
  test("registers when it has no dependency", async (t) => {
    const node = new Node({ cluster: "service" });

    t.after(() => node.close());

    const db = await createService(node, {
      name: "db",
      setup: ({ node }) => ({
        self: () => node.nodeId,
      }),
    });

    assert.equal(db.status, "ready");
    assert.equal(db.node, node);
    assert.equal(registered(node, "db"), true);
  });

  test("primes before announcing the candidate", async (t) => {
    const node = new Node({ cluster: "service-prime" });
    const order: number[] = [];

    t.after(() => node.close());

    const seen = () =>
      order.push(
        node
          .registrations()
          .filter((instance) => instance.service === "db").length,
      );

    await createService(node, {
      name: "db",
      prime: async () => {
        seen();
      },
      setup: () => {
        seen();

        return { ping: () => "pong" };
      },
    });

    assert.deepEqual(order, [0, 1]);
  });

  test("waits for its dependency before registering", async (t) => {
    const node = new Node({ cluster: "service" });

    t.after(() => node.close());

    const api = createService(node, {
      name: "api",
      requires: ["db"],
      setup: () => ({ ping: () => "pong" }),
    });

    await Promise.resolve();

    assert.equal((await api).status, "waiting");
    assert.equal(registered(node, "api"), false);

    await createService(node, { name: "db", setup: () => ({ get: () => 1 }) });

    await waitFor(() => registered(node, "api"));

    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const slow = createService(node, {
      name: "slow",
      requires: ["db"],
      setup: async () => {
        await gate;

        return { ping: () => "pong" };
      },
    });

    await Promise.resolve();

    assert.equal(registered(node, "slow"), false);

    release();
    await slow;

    assert.equal(registered(node, "slow"), true);
  });

  test("unregisters when its dependency disappears and returns", async (t) => {
    const node = new Node({ cluster: "service" });
    const dbOptions = { name: "db", setup: () => ({ get: () => 1 }) };

    t.after(() => node.close());

    const db = await createService(node, dbOptions);
    await createService(node, {
      name: "api",
      requires: ["db"],
      setup: () => ({ ping: () => "pong" }),
    });

    await waitFor(() => registered(node, "api"));

    db.stop();

    await waitFor(() => !registered(node, "api"));

    await createService(node, dbOptions);

    await waitFor(() => registered(node, "api"));
  });

  test("waits for a stateful dependency's owner and keeps it through a demotion", async (t) => {
    const node = new Node({ cluster: "service" });

    t.after(() => node.close());

    serve(node, "db", { get: () => 1 }, {
      ...instanceMeta,
      stateful: true,
      phase: "candidate",
    });

    const api = await createService(node, {
      name: "api",
      requires: ["db"],
      setup: () => ({ ping: () => "pong" }),
    });

    assert.equal(api.status, "waiting");
    assert.equal(registered(node, "api"), false);

    node.register("db", {}, { ...instanceMeta, stateful: true });
    await waitFor(() => api.status === "ready");
    assert.equal(registered(node, "api"), true);

    node.register("db", {}, {
      ...instanceMeta,
      stateful: true,
      phase: "candidate",
    });
    await Promise.resolve();
    assert.equal(api.status, "ready");
    assert.equal(registered(node, "api"), true);

    api.stop();

    assert.equal(api.status, "stopped");
  });

  test("runs setup once across dependency flaps", async (t) => {
    const node = new Node({ cluster: "service" });
    let calls = 0;
    let closed = false;

    const dbOptions = { name: "db", setup: () => ({ get: () => 1 }) };
    const db = createService(node, dbOptions);
    await createService(node, {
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

    await db;
    await waitFor(() => registered(node, "api"));

    (await db).stop();
    await waitFor(() => !registered(node, "api"));

    assert.equal(closed, false);

    await createService(node, dbOptions);
    await waitFor(() => registered(node, "api"));

    assert.equal(calls, 1);
    assert.equal(await node.call("api", "ping"), "pong");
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

    const db = await createService(hub, {
      name: "db",
      setup: () => ({ get: () => 1 }),
    });
    const api = await createService(peer, {
      name: "api",
      requires: ["db"],
      setup: () => ({ ping: () => "pong" }),
    });

    await waitFor(() => registered(peer, "api"));

    api.stop();

    assert.equal(api.status, "stopped");
    assert.equal(registered(peer, "api"), false);

    const resumed = await createService(peer, {
      name: "api",
      requires: ["db"],
      setup: () => ({ ping: () => "pong" }),
    });

    await waitFor(() => registered(peer, "api"));

    db.stop();

    await waitFor(() => !registered(peer, "api"));
    assert.equal(resumed.status, "waiting");
  });

  test("stop disposes once and releases only its own registration", async (t) => {
    const node = new Node({ cluster: "service" });
    const disposed: string[] = [];
    const make = (name: string) =>
      createService(node, {
        name,
        setup: () => ({
          get: () => 1,
          [Symbol.dispose]: () => disposed.push(name),
        }),
      });
    const kept = make("kept");
    const dropped = make("dropped");

    t.after(() => node.close());

    await kept;
    await dropped;

    dropped.then((service) => service.stop());
    await waitFor(() => disposed.includes("dropped"));

    assert.equal(registered(node, "dropped"), false);
    assert.equal(registered(node, "kept"), true);
    assert.deepEqual(disposed, ["dropped"]);

    node.close();

    assert.deepEqual(disposed.sort(), ["dropped", "kept"]);
  });

  test("a throwing dispose does not abort the shutdown", async (t) => {
    const node = new Node({ cluster: "service" });
    const errors: unknown[] = [];
    const disposed: string[] = [];

    node.events.on("error", (error) => errors.push(error));

    const make = (name: string, dispose: () => void) =>
      createService(node, {
        name,
        setup: () => ({ get: () => 1, [Symbol.dispose]: dispose }),
      });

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
    const node = new Node({ cluster: "service" });
    const closed = new Node({ cluster: "service" });
    const draining = new Node({ cluster: "service" });
    let duplicated = 0;

    t.after(() => {
      node.close();
      closed.close();
    });

    closed.close();

    await assert.rejects(
      createService(closed, {
        name: "db",
        setup: () => ({ get: () => 1 }),
      }),
      (err: SwarmError) => err.code === "CLOSED",
    );

    const closing = draining.close({ drain: 1000 });

    await assert.rejects(
      createService(draining, {
        name: "db",
        setup: () => ({ get: () => 1 }),
      }),
      (err: SwarmError) => err.code === "CLOSED",
    );

    await closing;

    await createService(node, {
      name: "math",
      setup: () => ({ add: () => 1 }),
    });

    await assert.rejects(
      createService(node, {
        name: "math",
        setup: () => {
          duplicated += 1;
          return { add: () => 2 };
        },
      }),
      (err: SwarmError) => {
        return err.kind === "rejected" && err.code === "SERVICE_DUPLICATE";
      },
    );
    assert.equal(duplicated, 0);
    assert.equal(await node.call("math", "add"), 1);
  });

  test("rejects setup failures and leaves no registration", async (t) => {
    const node = new Node({ cluster: "service" });

    t.after(() => node.close());

    await assert.rejects(
      createService(node, {
        name: "broken",
        setup: () => {
          throw new Error("boom");
        },
      }),
      (err: SwarmError) => {
        return err.code === "SETUP_FAILED" && err.message === "boom";
      },
    );

    assert.equal(registered(node, "broken"), false);
  });

  test("the node closing stops the service", async (t) => {
    const node = new Node({ cluster: "service" });
    const db = await createService(node, {
      name: "db",
      setup: () => ({ get: () => 1 }),
    });

    await waitFor(() => db.status === "ready");

    node.close();

    assert.equal(db.status, "stopped");
  });
});
