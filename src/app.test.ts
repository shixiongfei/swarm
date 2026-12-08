/*
 * app.test.ts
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
import { createServer } from "node:net";
import type { AddressInfo } from "node:net";
import { createApp } from "./app.ts";
import { defineService } from "./shared.ts";
import { createService } from "./service.ts";
import { Node } from "./node.ts";
import { freePort, waitFor } from "./testutil.ts";
import type { SwarmError } from "./errors.ts";
import type { Service } from "./service.ts";

describe("App", () => {
  test("start listens and services can be added or removed later", async (t) => {
    const port = await freePort();
    const math = createService({
      name: "math",
      setup: async () => {
        await new Promise((resolve) => setTimeout(resolve, 20));

        return { add: (_ctx, a: number, b: number) => a + b };
      },
    });
    const late = createService({
      name: "late",
      setup: () => ({ add: (_ctx, a: number, b: number) => a + b }),
    });
    let attempts = 0;
    const flaky = createService({
      name: "flaky",
      setup: () => {
        attempts += 1;

        if (attempts === 1) {
          throw new Error("db is down");
        }

        return { ping: () => "pong" };
      },
    });

    const services = [math];

    const app = createApp({
      node: { cluster: "app" },
      listen: [`tcp://127.0.0.1:${port}`],
      services,
    });

    t.after(() => app.stop());

    assert.equal(await app.start(), app);

    assert.equal(math.status, "ready");
    assert.equal(await app.node.call("math", "add", [1, 2]), 3);

    assert.equal(await app.add(late), late);
    assert.equal(await app.node.call("late", "add", [2, 3]), 5);
    assert.equal(services.length, 1);

    for (let round = 0; round < 2; round += 1) {
      late.detach();
      assert.equal(await app.add(late), late);
      assert.equal(await app.node.call("late", "add", [2, 3]), 5);
    }

    await assert.rejects(app.add(flaky), { code: "SETUP_FAILED" });
    assert.equal(flaky.status, "idle");
    assert.equal(await app.node.call("late", "add", [2, 3]), 5);

    assert.equal(await app.add(flaky), flaky);
    assert.equal(await app.node.call("flaky", "ping"), "pong");

    app.remove(late);

    assert.equal(late.status, "idle");
    assert.equal(services.length, 1);
    await assert.rejects(app.node.call("late", "add", [2, 3]), {
      code: "NOT_FOUND",
    });

    await app.stop();

    await assert.rejects(app.add(late), { code: "APP_CLOSED" });
  });

  test("rejects services it cannot mount", async (t) => {
    const make = (name: string) =>
      createService({ name, setup: () => ({ ping: () => name }) });

    const first = make("math");
    const second = make("math");

    assert.throws(
      () => createApp({ node: { cluster: "app" }, services: [first, second] }),
      { code: "SERVICE_DUPLICATE" },
    );

    const other = new Node({ cluster: "app-other" });
    const taken = make("taken");

    t.after(() => other.close());

    await taken.attach(other);

    assert.throws(
      () => createApp({ node: { cluster: "app" }, services: [taken] }),
      { code: "SERVICE_ATTACHED" },
    );

    const app = createApp({ node: { cluster: "app" }, services: [first] });

    t.after(() => app.stop());

    await assert.rejects(app.add(taken), { code: "SERVICE_ATTACHED" });

    await app.start();

    await assert.rejects(app.add(second), { code: "SERVICE_DUPLICATE" });
    assert.equal(second.status, "idle");
    assert.equal(taken.status, "ready");
    assert.equal(await app.node.call("math", "ping"), "math");
  });

  test("does not detach a service that belongs to another node", async (t) => {
    const other = new Node({ cluster: "app-other" });
    const math = createService({
      name: "math",
      setup: () => ({ add: (_ctx, a: number, b: number) => a + b }),
    });
    const app = createApp({ node: { cluster: "app" }, services: [math] });

    t.after(() => {
      other.close();
      return app.stop();
    });

    await math.attach(other);

    await assert.rejects(app.start(), { code: "SERVICE_ATTACHED" });

    await app.stop();

    app.remove(math);

    assert.equal(math.status, "ready");
    assert.equal(await other.call("math", "add", [1, 2]), 3);
  });

  test("rejects an invalid drain at construction", async (t) => {
    assert.throws(
      () => createApp({ node: { cluster: "app" }, drain: -1 }),
      { code: "INVALID_TIMEOUT" },
    );

    const app = createApp({ node: { cluster: "app" }, drain: 0 });

    t.after(() => app.stop());

    await app.start();
    await app.stop();

    assert.equal(app.node.isClosed, true);
  });

  test("start runs a single boot and is idempotent", async (t) => {
    const port = await freePort();
    let entered!: () => void;
    let release!: () => void;
    const opened = new Promise<void>((resolve) => (entered = resolve));
    const gate = new Promise<void>((resolve) => (release = resolve));
    const gone = createService({
      name: "gone",
      setup: async () => {
        entered();
        await gate;

        return { ping: () => "gone" };
      },
    });
    const app = createApp({
      node: { cluster: "app" },
      listen: [`tcp://127.0.0.1:${port}`],
      services: [gone],
    });
    const peer = new Node({ cluster: "app" });
    let setups = 0;
    const late = createService({
      name: "late",
      setup: () => {
        setups += 1;

        return { ping: () => "pong" };
      },
    });

    t.after(() => {
      release();
      app.stop();
      peer.close();
    });

    const first = app.start();
    const second = app.start();

    assert.equal(first, second);

    await opened;

    app.remove(gone);

    const added = app.add(late);
    const readded = app.add(gone);

    release();

    assert.equal(await first, app);
    assert.equal(await second, app);
    assert.equal(await app.start(), app);
    assert.equal(await added, late);
    assert.equal(await readded, gone);

    assert.equal(setups, 1);
    assert.equal(await app.node.call("late", "ping"), "pong");
    assert.equal(await app.node.call("gone", "ping"), "gone");

    assert.equal(await peer.connect(`tcp://127.0.0.1:${port}`), peer);
  });

  test("a service that detaches itself during setup is dropped", async (t) => {
    let suicide!: Service;

    suicide = createService({
      name: "suicide",
      setup: () => {
        suicide.detach();

        return { ping: () => "pong" };
      },
    });

    const app = createApp({ node: { cluster: "app" }, services: [suicide] });

    t.after(() => app.stop());

    await app.start();

    assert.equal(suicide.status, "idle");
    await assert.rejects(app.node.call("suicide", "ping"), {
      code: "NOT_FOUND",
    });
  });

  test("a failing setup rejects start and closes the node", async (t) => {
    const broken = createService({
      name: "broken",
      setup: () => {
        throw new Error("db is down");
      },
    });

    const app = createApp({ node: { cluster: "app" }, services: [broken] });

    t.after(() => app.stop());

    await assert.rejects(app.start(), (err: SwarmError) => {
      return err.code === "SETUP_FAILED" && err.message === "db is down";
    });

    assert.equal(broken.status, "idle");
    assert.equal(app.node.isClosed, true);
  });

  test("addresses report the bound port and advertise joins the mesh", async (t) => {
    const app = createApp({
      node: { cluster: "app" },
      listen: { url: "tcp://127.0.0.1:0", advertise: "tcp://127.0.0.1:0" },
    });

    t.after(() => app.stop());

    await app.start();

    assert.equal(app.addresses.length, 1);
    assert.notEqual(new URL(app.addresses[0]).port, "");

    const members = app.node.snapshot().members;

    assert.ok(members.some((member) => member.id === app.node.nodeId));
  });

  test("stop drains in-flight calls and shares one shutdown", async (t) => {
    const port = await freePort();
    let entered!: () => void;
    const started = new Promise<void>((resolve) => (entered = resolve));
    const events: string[] = [];
    const slow = createService({
      name: "slow",
      setup: () => ({
        work: async () => {
          entered();
          await new Promise((resolve) => setTimeout(resolve, 100));
          events.push("work");
          return "done";
        },
        [Symbol.dispose]: () => events.push("dispose"),
      }),
    });
    const aside = createService({
      name: "aside",
      setup: () => ({
        ping: () => "aside",
        [Symbol.dispose]: () => events.push("dispose:aside"),
      }),
    });

    const app = createApp({
      node: { cluster: "app", callTimeout: 5000 },
      listen: [`tcp://127.0.0.1:${port}`],
      services: [slow, aside],
      drain: 2000,
    });
    const peer = new Node({ cluster: "app", callTimeout: 5000 });

    t.after(() => {
      app.stop();
      peer.close();
    });

    await app.start();
    assert.equal(await peer.connect(`tcp://127.0.0.1:${port}`), peer);

    const pending = peer.call("slow", "work");

    await started;

    const first = app.stop();
    const second = app.stop();

    assert.equal(first, second);

    app.remove(aside);

    assert.deepEqual(
      app.node.registrations().map((instance) => instance.service),
      ["slow"],
    );

    await second;

    assert.equal(await pending, "done");
    assert.deepEqual(events, ["dispose:aside", "work", "dispose"]);
    assert.equal(app.node.isClosed, true);
  });

  test("onError receives node errors from the first tick", async (t) => {
    const seen: Error[] = [];
    const app = createApp({
      node: { cluster: "app" },
      onError: (error) => seen.push(error),
    });

    t.after(() => app.stop());

    const error = new Error("boom");

    app.node.events.emit("error", error);

    assert.deepEqual(seen, [error]);
  });

  test("stop detaches services and closes the node", async (t) => {
    const disposed: string[] = [];
    const make = (name: string) =>
      createService({
        name,
        setup: () => ({
          get: () => 1,
          [Symbol.dispose]: () => {
            disposed.push(name);
          },
        }),
      });

    const app = createApp({
      node: { cluster: "app" },
      services: [make("math"), make("cache")],
    });

    t.after(() => app.stop());

    await app.start();
    await waitFor(() => app.node.snapshot().services.length === 2);

    await app.stop();

    assert.deepEqual(disposed, ["math", "cache"]);
    assert.equal(app.node.snapshot().services.length, 0);
  });

  test("stop is idempotent and terminal", async (t) => {
    const fresh = createApp({ node: { cluster: "app" } });
    const used = createApp({ node: { cluster: "app" } });

    t.after(() => Promise.all([fresh.stop(), used.stop()]));

    await fresh.stop();
    await fresh.stop();

    assert.equal(fresh.node.isClosed, true);

    await used.start();
    await used.stop();

    for (const app of [fresh, used]) {
      await assert.rejects(app.start(), (err: SwarmError) => {
        return err.code === "APP_CLOSED";
      });
    }
  });

  test("closing the node directly stops the app", async (t) => {
    const math = createService({
      name: "math",
      setup: () => ({
        add: (_ctx, a: number, b: number) => a + b,
      }),
    });

    const app = createApp({ node: { cluster: "app" }, services: [math] });

    t.after(() => app.stop());

    await app.start();
    await waitFor(() => math.status === "ready");

    app.node.close();

    assert.equal(math.status, "idle");

    await assert.rejects(app.start(), (err: SwarmError) => {
      return err.code === "APP_CLOSED";
    });
  });

  test("a failed start closes the node and stays stopped", async (t) => {
    const blocker = createServer();

    await new Promise<void>((resolve) =>
      blocker.listen(0, "127.0.0.1", resolve),
    );

    const taken = (blocker.address() as AddressInfo).port;

    const open = await freePort();
    const math = createService({
      name: "math",
      setup: () => ({
        add: (_ctx, a: number, b: number) => a + b,
      }),
    });

    const app = createApp({
      node: { cluster: "app" },
      listen: [`tcp://127.0.0.1:${open}`, `tcp://127.0.0.1:${taken}`],
      services: [math],
    });

    t.after(() => {
      blocker.close();
      return app.stop();
    });

    await assert.rejects(() => app.start());

    assert.equal(math.status, "idle");
    assert.equal(app.node.isClosed, true);

    await assert.rejects(app.start(), (err: SwarmError) => {
      return err.code === "APP_CLOSED";
    });

    await waitFor(async () => {
      const probe = createServer();

      try {
        await new Promise<void>((resolve, reject) => {
          probe.once("error", reject);
          probe.listen(open, "127.0.0.1", resolve);
        });

        return true;
      } catch {
        return false;
      } finally {
        await new Promise<void>((resolve) => probe.close(() => resolve()));
      }
    });
  });

  test("stop wins over an in-flight start or add", async (t) => {
    const gated = (name: string) => {
      let release!: () => void;
      let entered!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      const opened = new Promise<void>((resolve) => (entered = resolve));
      const service = createService({
        name,
        setup: async () => {
          entered();
          await gate;

          return { ping: () => name };
        },
      });

      return { service, opened, release };
    };
    const isClosed = (err: SwarmError) => err.code === "APP_CLOSED";

    {
      const { service, opened, release } = gated("math");
      const app = createApp({
        node: { cluster: "app" },
        listen: ["tcp://127.0.0.1:0"],
        services: [service],
      });

      t.after(() => app.stop());

      const starting = app.start();

      await opened;
      await app.stop();
      release();

      await assert.rejects(starting, isClosed);

      assert.equal(service.status, "idle");
      assert.equal(app.node.isClosed, true);
    }

    {
      const app = createApp({
        node: { cluster: "app" },
        listen: ["tcp://127.0.0.1:0"],
      });

      t.after(() => app.stop());

      const starting = app.start();

      await app.stop();

      await assert.rejects(starting, isClosed);
    }

    {
      const { service, opened, release } = gated("late");
      const app = createApp({ node: { cluster: "app" } });

      t.after(() => app.stop());

      await app.start();

      const adding = app.add(service);

      await opened;
      await app.stop();
      release();

      await assert.rejects(adding, isClosed);

      assert.equal(service.status, "idle");
    }
  });

  test("start attaches and joins the configured ports", async (t) => {
    const first = new MessageChannel();
    const second = new MessageChannel();
    const left = createService({
      name: "left",
      setup: () => ({ ping: () => "left" }),
    });
    const right = createService({
      name: "right",
      setup: () => ({ ping: () => "right" }),
    });
    const a = createApp({
      node: { cluster: "ports" },
      attach: [first.port1, second.port1],
      services: [left],
    });
    const b = createApp({
      node: { cluster: "ports" },
      join: [first.port2, second.port2],
      services: [right],
    });

    t.after(async () => {
      await Promise.all([a.stop(), b.stop()]);
      first.port1.close();
      first.port2.close();
      second.port1.close();
      second.port2.close();
    });

    assert.equal(a.node.snapshot().links.length, 0);
    assert.equal(b.node.snapshot().links.length, 0);

    await Promise.all([a.start(), b.start()]);

    assert.equal(a.node.snapshot().links.length, 2);
    assert.equal(b.node.snapshot().links.length, 2);

    await a.node.waitFor("right", { timeout: 1000 });
    await b.node.waitFor("left", { timeout: 1000 });

    assert.equal(await a.node.call("right", "ping"), "right");
    assert.equal(await b.node.call("left", "ping"), "left");

    await a.stop();
    await b.stop();

    assert.equal(a.node.snapshot().links.length, 0);
    assert.equal(b.node.snapshot().links.length, 0);

    const single = new MessageChannel();
    const c = createApp({
      node: { cluster: "ports-single" },
      attach: single.port1,
      services: [left],
    });
    const d = createApp({
      node: { cluster: "ports-single" },
      join: single.port2,
      services: [right],
    });

    t.after(async () => {
      await Promise.all([c.stop(), d.stop()]);
      single.port1.close();
      single.port2.close();
    });

    await Promise.all([c.start(), d.start()]);

    assert.equal(c.node.snapshot().links.length, 1);
    assert.equal(d.node.snapshot().links.length, 1);

    await c.node.waitFor("right", { timeout: 1000 });
    assert.equal(await c.node.call("right", "ping"), "right");
  });

  test("passes the node config through, including passive", async (t) => {
    const math = createService({
      name: "math",
      setup: () => ({ add: (_ctx, a: number, b: number) => a + b }),
    });
    const app = createApp({
      node: { cluster: "app-passive", passive: "ghost" },
      services: [math],
    });

    t.after(() => app.stop());

    assert.equal(app.node.passive, "ghost");

    await app.start();

    assert.equal(app.node.passive, "ghost");
    assert.equal(math.status, "ready");
    assert.equal(await app.node.call("math", "add", [1, 2]), 3);

    const counter = defineService({ name: "counter", state: () => 0 }).serve();

    assert.throws(
      () =>
        createApp({
          node: { cluster: "app-leaf", passive: "leaf" },
          services: [counter],
        }),
      {
        code: "STATEFUL_ON_LEAF",
        message: "stateful service counter cannot attach to a leaf node",
      },
    );

    const edge = createService({ name: "edge", setup: () => ({}) });
    const leaf = createApp({
      node: { cluster: "app-leaf", passive: "leaf" },
      services: [edge],
    });

    t.after(() => leaf.stop());

    await assert.rejects(leaf.add(counter), {
      code: "STATEFUL_ON_LEAF",
      message: "stateful service counter cannot attach to a leaf node",
    });

    await leaf.start();

    assert.equal(leaf.node.passive, "leaf");
    assert.equal(edge.status, "ready");
  });
});
