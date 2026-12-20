/*
 * transport.test.ts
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
import { createConnection, createServer } from "node:net";
import { WebSocket } from "ws";
import { createEpoch } from "./epoch.ts";
import { Transport } from "./transport.ts";
import { LinkStream } from "./linkstream.ts";
import { waitFor, within } from "./testutil.ts";
import { SwarmError } from "./errors.ts";
import type { Client } from "./client.ts";
import type { Envelope } from "./envelope.ts";
import type { Link } from "./link.ts";
import type { WsClientOptions } from "./wsclient.ts";
import type { Socket, AddressInfo } from "node:net";

type Attach = {
  link: Link;
  expected: string | undefined;
  addr: string | undefined;
  auto: boolean | undefined;
};

function makeTransport(seeds: Array<string | URL> = []) {
  const joins: Link[] = [];
  const attaches: Attach[] = [];
  const errors: Error[] = [];

  const transport = new Transport({
    epoch: createEpoch(),
    nodeId: "node-1",
    cluster: "test",
    handshakeTimeout: 15000,
    seeds,
    join: (link) => joins.push(link),
    attach: (link, expected, addr, auto) => {
      attaches.push({ link, expected, addr, auto });
    },
    onError: (error) => errors.push(error as Error),
  });

  return { transport, joins, attaches, errors };
}

type FakeClient = Client & { connectCount: number; closeCount: number };

function fakeClient(): FakeClient {
  const client = {
    connectCount: 0,
    closeCount: 0,
    connect() {
      client.connectCount += 1;
      return Promise.resolve(client);
    },
    close() {
      client.closeCount += 1;
    },
  };

  return client as unknown as FakeClient;
}

type CreateClient = (
  url: string | URL,
  options?: WsClientOptions,
  expected?: string,
) => Promise<Client>;

function stubCreate(transport: Transport, create: CreateClient) {
  (
    transport as unknown as {
      createClient: CreateClient;
    }
  ).createClient = create;
}

function seedTransport(seeds: Array<string | URL> = []) {
  const { transport } = makeTransport(seeds);
  const created: Array<{ addr: string; expected?: string }> = [];
  const clients: FakeClient[] = [];

  stubCreate(transport, (url, _options, expected) => {
    created.push({ addr: String(url), expected });
    const client = fakeClient();
    clients.push(client);
    return Promise.resolve(client as unknown as Client);
  });

  return { transport, created, clients };
}

const tick = () => new Promise<void>((resolve) => setTimeout(resolve, 0));

function closeLinks(...arrays: Link[][]) {
  for (const links of arrays) {
    for (const link of links) {
      link.close();
    }
  }
}

describe("Transport", () => {
  test("open listens on tcp and dispose closes the server", async () => {
    const { transport } = makeTransport();
    const server = await transport.open({ url: "tcp://127.0.0.1:0" });

    assert.equal(server.port > 0, true);

    transport.dispose();

    await assert.rejects(server.listen());
  });

  test("close closes a server and forgets it", async (t) => {
    const { transport } = makeTransport();
    const server = await transport.open({ url: "tcp://127.0.0.1:0" });
    const port = server.port;

    t.after(() => transport.dispose());

    transport.close(server);
    transport.close(server);

    await assert.rejects(server.listen());

    const again = await transport.open({ url: `tcp://127.0.0.1:${port}` });

    assert.equal(again.port, port);
  });

  test("a server error is reported without closing the listener", async (t) => {
    const { transport, joins, errors } = makeTransport();
    const tcpSockets: Socket[] = [];
    const wsSockets: WebSocket[] = [];

    t.after(() => {
      for (const socket of tcpSockets) {
        socket.destroy();
      }

      for (const socket of wsSockets) {
        if (socket.readyState === WebSocket.CONNECTING) {
          socket.on("error", () => {});
        }

        socket.terminate();
      }

      closeLinks(joins);
      transport.dispose();
    });

    const tcp = await transport.open({ url: "tcp://127.0.0.1:0" });
    const ws = await transport.open({ url: "ws://127.0.0.1:0" });

    for (const server of [tcp, ws]) {
      server.events.emit("error", new Error("boom"));
    }

    assert.deepEqual(
      errors.map((error) => error.message),
      ["boom", "boom"],
    );

    await tcp.listen();
    await ws.listen();

    tcpSockets.push(createConnection({ port: tcp.port, host: "127.0.0.1" }));

    const client = new WebSocket(`ws://127.0.0.1:${ws.port}`);

    wsSockets.push(client);

    await waitFor(() => joins.length === 2);

    if (client.readyState === WebSocket.CONNECTING) {
      await new Promise<void>((resolve, reject) => {
        client.once("open", () => resolve());
        client.once("error", reject);
      });
    }
  });

  test("web socket links report listener failures to the configured onError", async (t) => {
    const { transport, joins, attaches, errors } = makeTransport();
    const sockets: WebSocket[] = [];

    t.after(() => {
      for (const socket of sockets) {
        socket.terminate();
      }

      closeLinks(
        joins,
        attaches.map((attach) => attach.link),
      );
      transport.dispose();
    });

    const server = await transport.open({ url: "ws://127.0.0.1:0" });

    await server.listen();

    sockets.push(new WebSocket(`ws://127.0.0.1:${server.port}`));

    await waitFor(() => joins.length === 1);
    await transport.connect({ url: `ws://127.0.0.1:${server.port}` });

    assert.equal(attaches.length, 1);

    for (const link of [joins[0], attaches[0].link]) {
      link.events.on("drop", () => {
        throw new Error("boom-drop");
      });
      link.events.emit(
        "drop",
        new SwarmError("failed", "FRAME_DROPPED", "bad frame", false),
      );
    }

    assert.deepEqual(
      errors.map((error) => error.message),
      ["boom-drop", "boom-drop"],
    );
  });

  test("open rejects web socket options on a tcp url", async (t) => {
    const { transport } = makeTransport();

    t.after(() => transport.dispose());

    await assert.rejects(
      transport.open({ url: "tcp://127.0.0.1:0", ws: {} }),
      (err: SwarmError) =>
        err.kind === "rejected" &&
        err.message === "tcp listen does not support http",
    );
  });

  test("open rejects wss without tls options", async (t) => {
    const { transport } = makeTransport();

    t.after(() => transport.dispose());

    await assert.rejects(
      transport.open({ url: "wss://127.0.0.1:0" }),
      (err: SwarmError) =>
        err.kind === "rejected" &&
        err.message === "wss listen requires tls options",
    );
  });

  test("open rejects a port that is already in use", async (t) => {
    const blocker = createServer();

    await new Promise<void>((resolve) =>
      blocker.listen(0, "127.0.0.1", resolve),
    );

    const { port } = blocker.address() as AddressInfo;

    const { transport } = makeTransport();

    t.after(() => {
      transport.dispose();
      blocker.close();
    });

    await assert.rejects(transport.open({ url: `tcp://127.0.0.1:${port}` }));
  });

  test("connect tracks a client and attaches it with the url", async (t) => {
    const hub = makeTransport();
    const peer = makeTransport();
    const server = await hub.transport.open({ url: "tcp://127.0.0.1:0" });

    t.after(() => {
      closeLinks(
        hub.joins,
        peer.attaches.map((entry) => entry.link),
      );
      peer.transport.dispose();
      hub.transport.dispose();
    });

    await peer.transport.connect({ url: `tcp://127.0.0.1:${server.port}` });

    await waitFor(() => hub.joins.length === 1);
    assert.equal(peer.attaches.length, 1);
    assert.equal(peer.attaches[0].expected, undefined);
    assert.equal(peer.attaches[0].addr, `tcp://127.0.0.1:${server.port}`);
  });

  test("a client that was never adopted does not block connect", async (t) => {
    const hub = makeTransport();
    const peer = makeTransport();
    const server = await hub.transport.open({ url: "tcp://127.0.0.1:0" });
    const url = `tcp://127.0.0.1:${server.port}`;
    const abandoned = await peer.transport.createClient(url);

    t.after(() => {
      closeLinks(
        hub.joins,
        peer.attaches.map((entry) => entry.link),
      );
      peer.transport.dispose();
      hub.transport.dispose();
    });

    abandoned.close();

    await peer.transport.connect({ url });

    assert.equal(peer.attaches.length, 1);
    await waitFor(() => hub.joins.length === 1);
  });

  test("concurrent connect calls share one client", async (t) => {
    const hub = makeTransport();
    const peer = makeTransport();
    const server = await hub.transport.open({ url: "tcp://127.0.0.1:0" });
    const url = `tcp://127.0.0.1:${server.port}`;

    t.after(() => {
      closeLinks(
        hub.joins,
        peer.attaches.map((entry) => entry.link),
      );
      peer.transport.dispose();
      hub.transport.dispose();
    });

    await Promise.all([
      peer.transport.connect({ url }),
      peer.transport.connect({ url }),
    ]);

    assert.equal(peer.attaches.length, 1);
    await waitFor(() => hub.joins.length === 1);
  });

  test("a later caller can abort its wait without closing the shared connect", async (t) => {
    const peer = makeTransport();
    const sockets: Socket[] = [];
    const server = createServer((socket) => sockets.push(socket));

    await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", resolve),
    );

    const port = (server.address() as { port: number }).port;
    const url = `ws://127.0.0.1:${port}`;

    t.after(() => {
      peer.transport.dispose();
      for (const socket of sockets) {
        socket.destroy();
      }
      server.close();
    });

    const first = peer.transport.connect({ url }).then(
      () => "connected",
      (error: SwarmError) => error.kind,
    );

    const controller = new AbortController();
    const second = peer.transport
      .connect({ url, signal: controller.signal })
      .then(
        () => "connected",
        (error: SwarmError) => error.kind,
      );

    await waitFor(() => sockets.length === 1);
    controller.abort();

    assert.equal(await second, "cancelled");
    assert.equal(await within(first, 50), undefined);
  });

  test("a cancelled creator leaves its address reusable", async (t) => {
    const sockets: Socket[] = [];
    const server = createServer((socket) => sockets.push(socket));

    await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", resolve),
    );

    const port = (server.address() as { port: number }).port;
    const url = `tcp://127.0.0.1:${port}`;

    t.after(() => {
      for (const socket of sockets) {
        socket.destroy();
      }
      server.close();
    });

    const before = makeTransport();

    t.after(() => before.transport.dispose());

    const early = new AbortController();
    const cancelled = before.transport
      .connect({ url, signal: early.signal })
      .then(
        () => "connected",
        (error: SwarmError) => error.kind,
      );

    early.abort();

    assert.equal(await cancelled, "cancelled");

    const retried = await before.transport.connect({ url }).then(
      () => "connected",
      (error: SwarmError) => error.kind,
    );

    assert.equal(retried, "connected");

    const after = makeTransport();

    t.after(() => after.transport.dispose());

    const late = new AbortController();

    await after.transport.connect({ url, signal: late.signal });
    late.abort();

    const resumed = await after.transport.connect({ url }).then(
      () => "connected",
      (error: SwarmError) => error.kind,
    );

    assert.equal(resumed, "connected");
  });

  test("a shared tcp listener replays the routing frame to the link", async (t) => {
    const shared = createServer();
    const joins: Link[] = [];
    const frames: Envelope[] = [];

    await new Promise<void>((resolve) =>
      shared.listen(0, "127.0.0.1", resolve),
    );

    const port = (shared.address() as AddressInfo).port;
    const transport = new Transport({
      epoch: createEpoch(),
      nodeId: "node-1",
      cluster: "alpha",
      handshakeTimeout: 15000,
      join: (link) => {
        joins.push(link);
        link.events.on("envelope", (message) => frames.push(message));
      },
      attach: () => {},
      onError: () => {},
    });

    t.after(() => {
      closeLinks(joins);
      transport.dispose();
      shared.close();
    });

    await transport.open({ url: `tcp://127.0.0.1:${port}`, tcp: { server: shared }, });

    const socket = createConnection({ host: "127.0.0.1", port });

    socket.on("error", () => {});
    await new Promise<void>((resolve) => socket.once("connect", resolve));

    const peer = new LinkStream(socket, "peer-1", createEpoch(), true);

    peer.hello(1, "token", "alpha");

    await waitFor(() => joins.length === 1);

    assert.equal(joins[0].nodeId, "node-1");
    assert.deepEqual(
      frames.map((message) => (message as { cluster: string }).cluster),
      ["alpha"],
    );

    peer.close();
  });

  test("createClient attaches with the expected peer id", async (t) => {
    const hub = makeTransport();
    const peer = makeTransport();
    const server = await hub.transport.open({ url: "tcp://127.0.0.1:0" });
    const url = `tcp://127.0.0.1:${server.port}`;
    const client = await peer.transport.createClient(url, undefined, "peer-7");

    t.after(() => {
      client.close();
      closeLinks(
        hub.joins,
        peer.attaches.map((entry) => entry.link),
      );
      peer.transport.dispose();
      hub.transport.dispose();
    });

    await client.connect();

    assert.equal(peer.attaches.length, 1);
    assert.equal(peer.attaches[0].expected, "peer-7");
  });
});

describe("Transport seeds and dials", () => {
  test("addSeed ignores a duplicate seed and dials the new one", async (t) => {
    const { transport, created } = seedTransport();
    const seed = "tcp://10.0.0.9:9";

    t.after(() => transport.dispose());

    transport.addSeed(seed);
    transport.addSeed(seed);

    await tick();

    assert.deepEqual(transport.listSeeds(), [seed]);
    assert.deepEqual(created, [{ addr: seed, expected: undefined }]);
  });

  test("listSeeds omits credentials from seeds", (t) => {
    const { transport } = seedTransport([
      "ws://user:pass@10.0.0.9:9",
      "tcp://user:pass@10.0.0.9:10",
    ]);

    t.after(() => transport.dispose());

    assert.deepEqual(transport.listSeeds(), [
      "ws://10.0.0.9:9/",
      "tcp://10.0.0.9:10",
    ]);
  });

  test("removeSeed forgets a seed without dialing", async (t) => {
    const { transport, created } = seedTransport();

    t.after(() => transport.dispose());

    transport.addSeed("tcp://10.0.0.9:9");
    transport.removeSeed("tcp://10.0.0.9:9");
    transport.removeSeed("tcp://10.0.0.9:10");

    await tick();

    assert.deepEqual(transport.listSeeds(), []);
    assert.equal(created.length, 1);
  });

  test("discover dials every seed once", async (t) => {
    const seeds = ["tcp://10.0.0.9:9", "tcp://10.0.0.9:10"];
    const { transport, created } = seedTransport(seeds);

    t.after(() => transport.dispose());

    transport.discover();
    transport.discover();

    await tick();

    assert.deepEqual(
      created.map((entry) => entry.addr),
      seeds,
    );
  });

  test("addSeed dials a seed whose earlier dial failed", async (t) => {
    const { transport } = makeTransport();
    const addr = "tcp://10.0.0.9:9";
    const created: string[] = [];
    let failed = false;

    t.after(() => transport.dispose());

    stubCreate(transport, (url) => {
      created.push(String(url));

      if (!failed) {
        failed = true;
        return Promise.reject(new Error("boom"));
      }

      return Promise.resolve(fakeClient() as unknown as Client);
    });

    transport.addSeed(addr);
    await tick();
    transport.addSeed(addr);
    await tick();

    assert.equal(created.length, 2);
    assert.equal(transport.has(addr), true);
  });

  test("dial ignores a failed create and retries later", async (t) => {
    const { transport } = makeTransport();
    const addr = "tcp://10.0.0.9:9";
    const created: string[] = [];
    let failed = false;

    t.after(() => transport.dispose());

    stubCreate(transport, (url) => {
      created.push(String(url));

      if (!failed) {
        failed = true;
        return Promise.reject(new Error("boom"));
      }

      return Promise.resolve(fakeClient() as unknown as Client);
    });

    await transport.dial(addr);
    assert.equal(transport.has(addr), false);

    await transport.dial(addr);
    assert.equal(transport.has(addr), true);
    assert.equal(created.length, 2);
  });

  test("drop closes the client and forgets the dial", async (t) => {
    const { transport, clients } = seedTransport();
    const addr = "tcp://10.0.0.9:9";

    t.after(() => transport.dispose());

    await transport.dial(addr);
    assert.equal(transport.has(addr), true);

    transport.drop(addr);

    assert.equal(clients[0].closeCount, 1);
    assert.equal(transport.has(addr), false);
  });

  test("a stale create never takes over the dial that replaced it", async (t) => {
    const { transport } = makeTransport();
    const addr = "tcp://10.0.0.9:9";
    const pending: Array<(client: Client) => void> = [];

    t.after(() => transport.dispose());

    stubCreate(
      transport,
      () => new Promise<Client>((resolve) => pending.push(resolve)),
    );

    const first = transport.dial(addr);

    transport.drop(addr);

    const second = transport.dial(addr);
    const stale = fakeClient();
    const fresh = fakeClient();

    pending[0](stale as unknown as Client);
    await first;

    pending[1](fresh as unknown as Client);
    await second;

    const record = (
      transport as unknown as {
        dials: Map<string, { client?: unknown }>;
      }
    ).dials.get(addr);

    assert.equal(record?.client, fresh as unknown as Client);
    assert.equal(stale.connectCount, 0);
    assert.equal(stale.closeCount, 1);
    assert.equal(fresh.closeCount, 0);

    transport.drop(addr);

    assert.equal(fresh.closeCount, 1);
    assert.equal(transport.has(addr), false);
  });

  test("dispose drops every dial", async (t) => {
    const { transport, clients } = seedTransport();
    const first = "tcp://10.0.0.9:9";
    const second = "tcp://10.0.0.9:10";

    t.after(() => transport.dispose());

    await transport.dial(first);
    await transport.dial(second);

    transport.dispose();

    assert.deepEqual(
      clients.map((client) => client.closeCount),
      [1, 1],
    );
    assert.equal(transport.has(first), false);
    assert.equal(transport.has(second), false);
  });

  test("dial closes the client when the transport is already closed", async (t) => {
    const { transport, clients } = seedTransport();
    const addr = "tcp://10.0.0.9:9";

    t.after(() => transport.dispose());

    transport.dispose();

    await transport.dial(addr);

    assert.equal(clients.length, 1);
    assert.equal(clients[0].closeCount, 1);
    assert.equal(transport.has(addr), false);
  });

  test("addSeed and removeSeed leave the caller's seeds untouched", async (t) => {
    const seeds = ["tcp://10.0.0.9:9"];
    const { transport } = seedTransport(seeds);

    t.after(() => transport.dispose());

    transport.addSeed("tcp://10.0.0.9:10");
    transport.removeSeed(seeds[0]);

    await tick();

    assert.deepEqual(seeds, ["tcp://10.0.0.9:9"]);
    assert.deepEqual(transport.listSeeds(), ["tcp://10.0.0.9:10"]);
  });

  test("addSeed and removeSeed accept url seeds", async (t) => {
    const { transport, created } = seedTransport();
    const seed = new URL("tcp://10.0.0.9:9");

    t.after(() => transport.dispose());

    transport.addSeed(seed);

    await tick();

    assert.deepEqual(transport.listSeeds(), ["tcp://10.0.0.9:9"]);
    assert.deepEqual(created, [
      { addr: "tcp://10.0.0.9:9", expected: undefined },
    ]);

    transport.removeSeed(seed);

    assert.deepEqual(transport.listSeeds(), []);
  });
});
