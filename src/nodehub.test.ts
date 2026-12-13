/*
 * nodehub.test.ts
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
import { Worker } from "node:worker_threads";
import type { Transferable } from "node:worker_threads";
import { Node } from "./node.ts";
import { serve, waitFor, within } from "./testutil.ts";
import type { SwarmError } from "./errors.ts";
import type { NodeLink } from "./nodelink.ts";
import type { WatchEvent } from "./registry.ts";

const source = new URL("./index.ts", import.meta.url).href;

type Role = "server" | "watcher" | "client" | "late" | "self";

function createWorker(role: Role, cluster: string) {
  const { port1, port2 } = new MessageChannel();
  const worker = new Worker(
    `
const { parentPort, workerData } = require("node:worker_threads");

(async () => {
  const { createNode, defineService } = await import(${JSON.stringify(source)});
  const node = createNode({ cluster: workerData.cluster });
  const port = workerData.port;

  if (${JSON.stringify(role)} === "server") {
    await defineService({ name: "echo", actions: () => ({ ping: (_ctx, value) => value * 2 }) }).serve(node);
    node.subscribe("news", (data) => parentPort.postMessage({ kind: "news", value: data }));
    node.attach(port);
    return;
  }

  if (${JSON.stringify(role)} === "watcher") {
    node.attach(port);
    node.watch("echo", (event) => parentPort.postMessage({ kind: "echo-" + event.type }));
    return;
  }

  if (${JSON.stringify(role)} === "late") {
    node.attach(port);
    await defineService({ name: "late", actions: () => ({ ping: () => 1 }) }).serve(node);
    return;
  }

  if (${JSON.stringify(role)} === "self") {
    await defineService({ name: "self", actions: () => ({ ping: () => 1 }) }).serve(node);
    node.watch("self", (event) => {
      if (event.type === "up") parentPort.postMessage({ kind: "self-up", value: event.instance.nodeId });
    });
    node.attach(port);
    return;
  }

  node.subscribe("news", (data) => parentPort.postMessage({ kind: "client-news", value: data }));
  node.attach(port);
  node.watch("echo", async (event) => {
    if (event.type !== "up") return;

    const value = await node.call("echo", "ping", [21]);
    parentPort.postMessage({ kind: "call", value });
    node.publish("news", "hello");
  });
})();
`,
    {
      eval: true,
      workerData: { port: port2, cluster },
      transferList: [port2 as unknown as Transferable],
    },
  );

  return { worker, port: port1 };
}

function message(worker: Worker, kind: string) {
  return new Promise<unknown>((resolve) => {
    worker.on("message", (value) => {
      if (value.kind === kind) {
        resolve(value.value);
      }
    });
  });
}

function collect(worker: Worker, kind: string, values: unknown[]) {
  worker.on("message", (value) => {
    if (value.kind === kind) {
      values.push(value.value);
    }
  });
}

describe("NodeHub", () => {
  test(
    "routes calls and topics between workers",
    { timeout: 5000 },
    async (t) => {
      const node = new Node({ cluster: "hub-routes", callTimeout: 2000 });
      const server = createWorker("server", "hub-routes");
      const client = createWorker("client", "hub-routes");
      const serverNews: unknown[] = [];
      const clientNews: unknown[] = [];
      const mainNews: unknown[] = [];

      node.subscribe("news", (data) => mainNews.push(data));

      t.after(async () => {
        node.close();
        await Promise.allSettled([
          server.worker.terminate(),
          client.worker.terminate(),
        ]);
      });

      collect(server.worker, "news", serverNews);
      collect(client.worker, "client-news", clientNews);

      const up = new Promise<WatchEvent>((resolve) =>
        node.watch("echo", (event) => {
          if (event.type === "up") {
            resolve(event);
          }
        }),
      );
      const called = message(client.worker, "call");

      node.join(server.port);
      node.join(client.port);

      await up;

      assert.equal(await node.call("echo", "ping", [5]), 10);
      assert.equal(await called, 42);

      await waitFor(
        () =>
          serverNews.length === 1 &&
          clientNews.length === 1 &&
          mainNews.length === 1,
      );

      assert.deepEqual(serverNews, ["hello"]);
      assert.deepEqual(clientNews, ["hello"]);
      assert.deepEqual(mainNews, ["hello"]);

      node.publish("news", "from-main");

      await waitFor(
        () =>
          serverNews.length === 2 &&
          clientNews.length === 2 &&
          mainNews.length === 2,
      );

      assert.deepEqual(serverNews, ["hello", "from-main"]);
      assert.deepEqual(clientNews, ["hello", "from-main"]);
      assert.deepEqual(mainNews, ["hello", "from-main"]);
    },
  );

  test(
    "closes only the link of the worker that exits",
    { timeout: 5000 },
    async (t) => {
      const node = new Node({ cluster: "hub-exit", callTimeout: 1000 });
      const server = createWorker("server", "hub-exit");
      const watcher = createWorker("watcher", "hub-exit");

      t.after(async () => {
        node.close();
        await Promise.allSettled([
          server.worker.terminate(),
          watcher.worker.terminate(),
        ]);
      });

      const up = new Promise<WatchEvent>((resolve) =>
        node.watch("echo", (event) => {
          if (event.type === "up") {
            resolve(event);
          }
        }),
      );
      const down = new Promise<WatchEvent>((resolve) =>
        node.watch("echo", (event) => {
          if (event.type === "down") {
            resolve(event);
          }
        }),
      );
      const echoUp = message(watcher.worker, "echo-up");
      const echoDown = message(watcher.worker, "echo-down");

      node.join(server.port);
      node.join(watcher.port);

      const instance = (await up).instance;

      await echoUp;
      await server.worker.terminate();

      assert.equal((await down).instance.nodeId, instance.nodeId);
      await echoDown;

      await assert.rejects(
        node.call("echo", "ping", [1]),
        (err: SwarmError) => err.kind === "not-found",
      );
    },
  );
  test(
    "keeps a registration made right after attach",
    { timeout: 5000 },
    async (t) => {
      const node = new Node({ cluster: "hub-late", callTimeout: 1000 });
      const late = createWorker("late", "hub-late");

      t.after(async () => {
        node.close();
        await Promise.allSettled([late.worker.terminate()]);
      });

      const up = new Promise<WatchEvent>((resolve) =>
        node.watch("late", (event) => {
          if (event.type === "up") {
            resolve(event);
          }
        }),
      );

      node.join(late.port);

      assert.equal((await up).instance.service, "late");
      assert.equal(await node.call("late", "ping"), 1);
    },
  );

  test(
    "does not echo a worker's own service back",
    { timeout: 5000 },
    async (t) => {
      const node = new Node({ cluster: "hub-echo", callTimeout: 1000 });
      const worker = createWorker("self", "hub-echo");
      const ups: unknown[] = [];

      t.after(async () => {
        node.close();
        await Promise.allSettled([worker.worker.terminate()]);
      });

      collect(worker.worker, "self-up", ups);

      node.join(worker.port);

      await waitFor(() => ups.length > 0);
      await new Promise<void>((resolve) => {
        node.watch("self", () => resolve());
      });
      await new Promise<void>((resolve) => setTimeout(resolve, 100));

      assert.equal(ups.length, 1);
      assert.equal(await node.call("self", "ping"), 1);
    },
  );

  test("closes the links it owns", async (t) => {
    const node = new Node({ cluster: "hub-own" });
    const hub = (
      node as unknown as {
        nodeHub: { links: readonly NodeLink[]; close(): void };
      }
    ).nodeHub;
    const { port1, port2 } = new MessageChannel();

    t.after(() => {
      node.close();
      port1.close();
      port2.close();
    });

    node.join(port1);

    await waitFor(() => hub.links.length === 1);

    const link = hub.links[0];
    const closed = new Promise<boolean>((resolve) => {
      link.events.on("close", () => resolve(true));
    });

    t.after(() => link.close());

    hub.close();

    assert.equal(await within(closed, 1000), true);
    assert.equal(hub.links.length, 0);
  });

  test("drops a link from another cluster", async (t) => {
    const hub = new Node({ cluster: "alpha" });
    const other = new Node({ cluster: "beta" });
    const chan = new MessageChannel();
    const ups: unknown[] = [];

    t.after(() => {
      hub.close();
      other.close();
      chan.port1.close();
      chan.port2.close();
    });

    serve(other, "beta-only", { ping: () => 1 });
    hub.watch("beta-only", (event) => ups.push(event));

    hub.join(chan.port1);
    other.attach(chan.port2);

    await new Promise((resolve) => setTimeout(resolve, 100));

    assert.deepEqual(ups, []);
    await assert.rejects(hub.call("beta-only", "ping"), { code: "NOT_FOUND" });
  });

  test("forwards the original publisher when relaying topics", async (t) => {
    const hub = new Node({ cluster: "origin" });
    const b = new Node({ cluster: "origin" });
    const c = new Node({ cluster: "origin" });
    const chanB = new MessageChannel();
    const chanC = new MessageChannel();

    t.after(() => {
      hub.close();
      b.close();
      c.close();
    });

    serve(b, "b-ready", { ping: () => 1 });
    serve(c, "c-ready", { ping: () => 1 });

    const bReady = new Promise((resolve) => hub.watch("b-ready", resolve));
    const cReady = new Promise((resolve) => hub.watch("c-ready", resolve));

    hub.join(chanB.port1);
    b.attach(chanB.port2);
    hub.join(chanC.port1);
    c.attach(chanC.port2);

    await bReady;
    await cReady;

    const received = new Promise((resolve) =>
      c.subscribe("news", (data, from) => resolve({ data, from })),
    );
    const hubReceived = new Promise((resolve) =>
      hub.subscribe("news", (data, from) => resolve({ data, from })),
    );
    let bLocal = 0;
    b.subscribe("news", () => {
      bLocal += 1;
    });

    b.publish("news", "hello");

    assert.deepEqual(await received, { data: "hello", from: b.nodeId });
    assert.deepEqual(await hubReceived, { data: "hello", from: b.nodeId });
    assert.equal(bLocal, 1);
  });
});
