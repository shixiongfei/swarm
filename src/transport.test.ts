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
import type { NodeLink } from "./nodelink.ts";
import type { WsClientOptions } from "./wsclient.ts";
import type { Socket, AddressInfo } from "node:net";

type Attach = {
  link: Link;
  expected: string | undefined;
  addr: string | undefined;
};

function makeTransport(dialTtl = 60000) {
  const joins: Link[] = [];
  const attaches: Attach[] = [];
  const errors: Error[] = [];

  const transport = new Transport({
    epoch: createEpoch(),
    nodeId: "node-1",
    cluster: "test",
    handshakeTimeout: 15000,
    dialTtl,
    connectTimeout: 15000,
    retryDelay: 1000,
    maxRetryDelay: 30000,
    link: ({ link, addr, expected }) => {
      if (addr === undefined) {
        joins.push(link);
      } else {
        attaches.push({ link, expected, addr });
      }

      return link as unknown as NodeLink;
    },
    onError: (error) => errors.push(error as Error),
    tlsFor: () => undefined,
  });

  return { transport, joins, attaches, errors };
}

type FakeClient = Client & { connectCount: number; closeCount: number };

type FakeLink = Link & { close: () => void };

function fakeLink(): FakeLink {
  const listeners: Array<() => void> = [];

  return {
    events: {
      on: (event: string, listener: () => void) => {
        if (event === "close") {
          listeners.push(listener);
        }
      },
    },
    close() {
      for (const listener of [...listeners]) {
        listener();
      }
    },
  } as unknown as FakeLink;
}

function fakeClient(online: () => void): FakeClient {
  let connected = false;
  const client = {
    connectCount: 0,
    closeCount: 0,
    events: { on: () => {} },
    connect() {
      client.connectCount += 1;

      if (!connected) {
        connected = true;
        online();
      }

      return Promise.resolve(client);
    },
    close() {
      client.closeCount += 1;
      connected = false;
    },
  };

  return client as unknown as FakeClient;
}

type DialTarget = { url: string | URL } | { path: string };

type CreateClient = (
  target: DialTarget,
  options: WsClientOptions | undefined,
  onLink: (link: Link) => void,
) => Promise<Client>;

function targetUrl(target: DialTarget) {
  return "url" in target ? String(target.url) : target.path;
}

function stubCreate(transport: Transport, create: CreateClient) {
  (
    transport as unknown as {
      createClient: CreateClient;
    }
  ).createClient = create;
}

function dialTransport(dialTtl = 60000) {
  const { transport } = makeTransport(dialTtl);
  const created: string[] = [];
  const clients: FakeClient[] = [];

  stubCreate(transport, (target, _options, onLink) => {
    created.push(targetUrl(target));
    const client = fakeClient(() => onLink(fakeLink()));
    clients.push(client);
    return Promise.resolve(client as unknown as Client);
  });

  return { transport, created, clients };
}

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

  test("open rejects cross-family listen options", async (t) => {
    const { transport } = makeTransport();

    t.after(() => transport.dispose());

    await assert.rejects(
      transport.open({ url: "tcp://127.0.0.1:0", ws: {} }),
      (err: SwarmError) =>
        err.kind === "rejected" &&
        err.message === "tcp listen does not support http",
    );

    await assert.rejects(
      transport.open({ url: "ws://127.0.0.1:0", tcp: { backlog: 1 } }),
      (err: SwarmError) =>
        err.kind === "rejected" &&
        err.message === "ws listen does not support tcp",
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

    const url = `tcp://127.0.0.1:${server.port}`;

    await peer.transport.connect({ url });

    await waitFor(() => hub.joins.length === 1);
    assert.equal(peer.attaches.length, 1);
    assert.equal(peer.attaches[0].expected, undefined);
    assert.equal(peer.attaches[0].addr, url);
    assert.equal(peer.transport.ownerOf(url), "connect");
  });

  test("a client that was never adopted does not block connect", async (t) => {
    const hub = makeTransport();
    const peer = makeTransport();
    const server = await hub.transport.open({ url: "tcp://127.0.0.1:0" });
    const url = `tcp://127.0.0.1:${server.port}`;
    const abandoned = await peer.transport.createClient({ url }, undefined, () => {});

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
      dialTtl: 60000,
      connectTimeout: 15000,
      retryDelay: 1000,
      maxRetryDelay: 30000,
      link: ({ link }) => {
        joins.push(link);
        link.events.on("envelope", (message) => frames.push(message));
        return link as unknown as NodeLink;
      },
      onError: () => {},
      tlsFor: () => undefined,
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

  test("dial attaches the expected peer id", async (t) => {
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

    await peer.transport.dial(url, "peer-7")?.pending;

    assert.equal(peer.attaches.length, 1);
    assert.equal(peer.attaches[0].expected, "peer-7");
    assert.equal(peer.transport.ownerOf(url), "auto");
  });
});

describe("Transport dials", () => {
  test("dial ignores a failed create and retries later", async (t) => {
    const { transport } = makeTransport();
    const addr = "tcp://10.0.0.9:9";
    const created: string[] = [];
    let failed = false;

    t.after(() => transport.dispose());

    stubCreate(transport, (target, _options, onLink) => {
      created.push(targetUrl(target));

      if (!failed) {
        failed = true;
        return Promise.reject(new Error("boom"));
      }

      return Promise.resolve(
        fakeClient(() => onLink(fakeLink())) as unknown as Client,
      );
    });

    await transport.dial(addr)?.pending?.catch(() => {});
    assert.equal(transport.has(addr), false);

    await transport.dial(addr)?.pending;
    assert.equal(transport.has(addr), true);
    assert.equal(created.length, 2);
  });

  test("heal expiration, keep, and drop ownership close the right client", async (t) => {
    t.mock.timers.enable({ apis: ["setTimeout", "Date"] });

    const { transport, clients } = dialTransport(30);
    const addr = "tcp://10.0.0.9:9";

    t.after(() => transport.dispose());

    await transport.dial(addr)?.pending;
    assert.equal(transport.has(addr), true);

    transport.heal(addr);
    t.mock.timers.tick(31);

    assert.equal(clients[0].closeCount, 1);
    assert.equal(transport.has(addr), false);

    await transport.dial(addr)?.pending;
    transport.heal(addr);
    transport.keep(addr);
    t.mock.timers.tick(31);

    assert.equal(clients[1].closeCount, 0);
    assert.equal(transport.has(addr), true);

    transport.drop(addr, "auto");

    assert.equal(clients[1].closeCount, 1);
    assert.equal(transport.has(addr), false);

    await transport.connect({ url: addr });
    transport.heal(addr);
    transport.drop(addr, "auto");
    assert.equal(clients[2].closeCount, 0);
    assert.equal(transport.has(addr), true);
    transport.drop(addr, "connect");
    assert.equal(clients[2].closeCount, 1);
    assert.equal(transport.has(addr), false);

    await transport.dial(addr)?.pending;
    await transport.connect({ url: addr });
    assert.equal(transport.ownerOf(addr), "connect");
    transport.drop(addr, "auto");
    assert.equal(clients[3].closeCount, 0);
    assert.equal(transport.has(addr), true);
    assert.equal(transport.ownerOf(addr), "connect");
    transport.drop(addr, "connect");
    assert.equal(clients[3].closeCount, 1);
    assert.equal(transport.has(addr), false);

    await transport.dial(addr)?.pending;
    await transport.connect({ url: addr });
    transport.drop(addr, "connect");
    assert.equal(clients[4].closeCount, 0);
    assert.equal(transport.ownerOf(addr), "auto");
    transport.drop(addr, "auto");
    assert.equal(clients[4].closeCount, 1);
    assert.equal(transport.has(addr), false);
  });

  test("a stale create never takes over the dial that replaced it", async (t) => {
    const { transport } = makeTransport();
    const addr = "tcp://10.0.0.9:9";
    const pending: Array<{
      resolve: (client: Client) => void;
      onLink: (link: Link) => void;
    }> = [];

    t.after(() => transport.dispose());

    stubCreate(
      transport,
      (_target, _options, onLink) =>
        new Promise<Client>((resolve) => pending.push({ resolve, onLink })),
    );

    const first = transport.dial(addr);
    assert.ok(first);

    transport.drop(addr);

    const second = transport.dial(addr);
    assert.ok(second);
    const stale = fakeClient(() => pending[0].onLink(fakeLink()));
    const fresh = fakeClient(() => pending[1].onLink(fakeLink()));

    pending[0].resolve(stale as unknown as Client);
    await first.pending?.catch(() => {});

    pending[1].resolve(fresh as unknown as Client);
    await second.pending;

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
    const { transport, clients } = dialTransport();
    const first = "tcp://10.0.0.9:9";
    const second = "tcp://10.0.0.9:10";

    t.after(() => transport.dispose());

    await transport.dial(first)?.pending;
    await transport.dial(second)?.pending;

    transport.dispose();

    assert.deepEqual(
      clients.map((client) => client.closeCount),
      [1, 1],
    );
    assert.equal(transport.has(first), false);
    assert.equal(transport.has(second), false);
  });

  test("dial closes the client when the transport is already closed", async (t) => {
    const { transport, clients } = dialTransport();
    const addr = "tcp://10.0.0.9:9";

    t.after(() => transport.dispose());

    transport.dispose();

    await transport.dial(addr)?.pending?.catch(() => {});

    assert.equal(clients.length, 1);
    assert.equal(clients[0].closeCount, 1);
    assert.equal(transport.has(addr), false);
  });

});
