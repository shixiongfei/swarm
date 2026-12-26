/*
 * tcpserver.test.ts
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
import { connect, createServer } from "node:net";
import { createEpoch } from "./epoch.ts";
import { SwarmError } from "./errors.ts";
import { TcpServer } from "./tcpserver.ts";
import { LinkStream } from "./linkstream.ts";
import { waitFor } from "./testutil.ts";
import { frame } from "./frame.ts";
import type { AddressInfo, Server as NetServer, Socket } from "node:net";
import { encode } from "./codec.ts";
import { protocolVersion } from "./envelope.ts";
import type { Envelope } from "./envelope.ts";

const host = "127.0.0.1";

function openSocket(port: number) {
  return new Promise<Socket>((resolve, reject) => {
    const socket = connect({ host, port });

    socket.once("connect", () => resolve(socket));
    socket.once("error", reject);
  });
}

async function sharedListener() {
  const server = createServer();

  await new Promise<void>((resolve) => server.listen(0, host, resolve));

  return server;
}

function portOf(server: NetServer) {
  return (server.address() as AddressInfo).port;
}

async function peerLink(server: NetServer) {
  const socket = await openSocket(portOf(server));

  socket.on("error", () => {});

  return new LinkStream(socket, "peer-1", createEpoch(), true);
}

describe("TcpServer", () => {
  test("accept emits online and tracks the connection", async () => {
    const server = new TcpServer(host, 0, createEpoch());
    const online = new Promise<Socket>((resolve) => {
      server.events.once("online", resolve);
    });

    await server.listen();

    assert.notEqual(server.port, 0);

    const client = await openSocket(server.port);
    const accepted = await online;

    const offline = new Promise<Socket>((resolve) => {
      server.events.once("offline", resolve);
    });

    client.destroy();

    assert.equal(await offline, accepted);

    server.close();
  });

  test("close stops listening and drops every connection", async () => {
    const server = new TcpServer(host, 0, createEpoch());
    const accepted: Socket[] = [];

    server.events.on("online", (socket) => accepted.push(socket));

    await server.listen();

    const first = await openSocket(server.port);
    const second = await openSocket(server.port);

    await waitFor(() => accepted.length === 2);

    const closed = Promise.all([
      new Promise<void>((resolve) => first.once("close", () => resolve())),
      new Promise<void>((resolve) => second.once("close", () => resolve())),
    ]);

    const offline: Socket[] = [];
    const dropped = new Promise<void>((resolve) => {
      server.events.on("offline", (socket) => {
        offline.push(socket);

        if (offline.length === 2) {
          resolve();
        }
      });
    });

    server.close();

    assert.equal(accepted.length, 2);

    await dropped;

    assert.equal(offline.length, 2);

    await closed;
  });

  test("listen rejects when the port is already in use", async () => {
    const first = new TcpServer(host, 0, createEpoch());

    await first.listen();

    const second = new TcpServer(host, first.port, createEpoch());

    await assert.rejects(
      () => second.listen(),
      (error: unknown) =>
        error instanceof SwarmError && error.kind === "failed",
    );

    first.close();
    second.close();

    const closing = new TcpServer(host, 0, createEpoch());
    const pending = closing.listen();

    closing.close();

    await assert.rejects(
      pending,
      (error: unknown) =>
        error instanceof SwarmError && error.code === "CLOSED",
    );
  });
});

describe("TcpServer shared port", () => {
  test("routes a shared port by the first cluster frame", async (t) => {
    const shared = await sharedListener();
    const routed: Array<{ cluster: string; first: Envelope }> = [];
    const route =
      (cluster: string) =>
      (_socket: Socket, first: Envelope) =>
        routed.push({ cluster, first });

    const alpha = new TcpServer(host, 0, createEpoch(), {
      listener: {
        server: shared,
        cluster: "alpha",
        handshakeTimeout: 1000,
        join: route("alpha"),
      },
    });
    const beta = new TcpServer(host, 0, createEpoch(), {
      listener: {
        server: shared,
        cluster: "beta",
        handshakeTimeout: 1000,
        join: route("beta"),
      },
    });

    t.after(() => {
      alpha.close();
      beta.close();
      shared.close();
    });

    await alpha.listen();
    await beta.listen();

    const link = await peerLink(shared);

    link.hello(1, "token", "beta");

    await waitFor(() => routed.length === 1);

    assert.equal(routed[0].cluster, "beta");
    assert.equal(routed[0].first.t, "hello");

    link.close();
  });

  test("rejects a conflicting cluster, timeout or connection listener on a shared port", async (t) => {
    const shared = await sharedListener();
    const first = new TcpServer(host, 0, createEpoch(), {
      listener: {
        server: shared,
        cluster: "alpha",
        handshakeTimeout: 1000,
        join: () => {},
      },
    });

    t.after(() => {
      first.close();
      shared.close();
    });

    await first.listen();

    const attempt = (cluster: string, handshakeTimeout: number) => () =>
      new TcpServer(host, 0, createEpoch(), {
        listener: {
          server: shared,
          cluster,
          handshakeTimeout,
          join: () => {},
        },
      });

    assert.throws(
      attempt("alpha", 1000),
      (error: unknown) =>
        error instanceof SwarmError &&
        error.kind === "rejected" &&
        error.message === "cluster is already listening on this port",
    );
    assert.throws(
      attempt("beta", 500),
      (error: unknown) =>
        error instanceof SwarmError &&
        error.kind === "rejected" &&
        error.message === "handshake timeout must match the shared server",
    );

    const busy = createServer();

    busy.on("connection", () => {});
    t.after(() => busy.close());

    assert.throws(
      () =>
        new TcpServer(host, 0, createEpoch(), {
          listener: {
            server: busy,
            cluster: "busy",
            handshakeTimeout: 1000,
            join: () => {},
          },
        }),
      (error: unknown) =>
        error instanceof SwarmError &&
        error.kind === "rejected" &&
        error.message === "tcp server already has connection listeners",
    );
  });

  test("listen rejects when the shared server is not listening", async () => {
    const shared = createServer();
    const server = new TcpServer(host, 0, createEpoch(), {
      listener: {
        server: shared,
        cluster: "alpha",
        handshakeTimeout: 1000,
        join: () => {},
      },
    });

    await assert.rejects(
      () => server.listen(),
      (error: unknown) =>
        error instanceof SwarmError &&
        error.kind === "rejected" &&
        error.message === "tcp server is not listening",
    );

    server.close();
  });

  test("drops a connection whose cluster is unknown", async (t) => {
    const shared = await sharedListener();
    const server = new TcpServer(host, 0, createEpoch(), {
      listener: {
        server: shared,
        cluster: "alpha",
        handshakeTimeout: 1000,
        join: () => {},
      },
    });

    t.after(() => {
      server.close();
      shared.close();
    });

    await server.listen();

    const link = await peerLink(shared);
    const closed = new Promise<void>((resolve) =>
      link.events.on("close", () => resolve()),
    );

    link.hello(1, "token", "unknown");

    await closed;
  });

  test("drops a connection whose first frame is not a handshake", async (t) => {
    const shared = await sharedListener();
    const server = new TcpServer(host, 0, createEpoch(), {
      listener: {
        server: shared,
        cluster: "alpha",
        handshakeTimeout: 1000,
        join: () => {},
      },
    });

    t.after(() => {
      server.close();
      shared.close();
    });

    await server.listen();

    const link = await peerLink(shared);
    const closed = new Promise<void>((resolve) =>
      link.events.on("close", () => resolve()),
    );

    link.send(frame({ t: "ping", from: "peer-1" }));

    await closed;

    const rawClosed = async (write: (socket: Socket) => void) => {
      const socket = await openSocket(portOf(shared));

      socket.on("error", () => {});

      const done = new Promise<void>((resolve) =>
        socket.once("close", () => resolve()),
      );

      write(socket);
      await done;
    };
    const overlong = new Uint8Array(4);

    new DataView(overlong.buffer).setUint32(0, 1024 * 1024, false);
    await rawClosed((socket) => socket.write(overlong));

    const hello = encode({
      t: "hello",
      from: "peer-1",
      version: protocolVersion,
      startup: 1,
      token: "token",
      cluster: "alpha",
    });
    const trailing = new Uint8Array(4 + hello.byteLength + 1);

    new DataView(trailing.buffer).setUint32(0, hello.byteLength, false);
    trailing.set(hello, 4);
    await rawClosed((socket) => socket.write(trailing));
  });

  test("drops a connection that never completes its first frame", async (t) => {
    const shared = await sharedListener();
    const server = new TcpServer(host, 0, createEpoch(), {
      listener: {
        server: shared,
        cluster: "alpha",
        handshakeTimeout: 60,
        join: () => {},
      },
    });

    t.after(() => {
      server.close();
      shared.close();
    });

    await server.listen();

    const link = await peerLink(shared);

    await new Promise<void>((resolve) =>
      link.events.on("close", () => resolve()),
    );

    for (const bytes of [
      new Uint8Array([0, 0]),
      new Uint8Array([0, 0, 0, 50, 1, 2, 3]),
    ]) {
      const raw = await openSocket(portOf(shared));

      raw.on("error", () => {});

      const closed = new Promise<void>((resolve) =>
        raw.once("close", () => resolve()),
      );

      raw.write(bytes);
      await closed;
    }

    const raw = await openSocket(portOf(shared));

    raw.on("error", () => {});
    raw.setNoDelay(true);

    const closed = new Promise<void>((resolve) =>
      raw.once("close", () => resolve()),
    );
    const header = new Uint8Array(4);

    new DataView(header.buffer).setUint32(0, 60000, false);
    raw.write(header);
    await new Promise<void>((resolve) => setTimeout(resolve, 10));
    raw.write(new Uint8Array(200000));
    await closed;
  });

  test("removes the connection listener when the last route closes", async (t) => {
    const shared = await sharedListener();
    const makeServer = (cluster: string) =>
      new TcpServer(host, 0, createEpoch(), {
        listener: {
          server: shared,
          cluster,
          handshakeTimeout: 1000,
          join: () => {},
        },
      });
    const alpha = makeServer("alpha");
    const beta = makeServer("beta");

    t.after(() => shared.close());

    await alpha.listen();
    await beta.listen();

    assert.equal(shared.listenerCount("connection"), 1);

    alpha.close();

    assert.equal(shared.listenerCount("connection"), 1);

    beta.close();

    assert.equal(shared.listenerCount("connection"), 0);
    assert.equal(shared.listening, true);
  });
});
