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

import { createEpoch } from "./epoch.ts";
import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { connect } from "node:net";
import { SwarmError } from "./errors.ts";
import { TcpServer } from "./tcpserver.ts";
import { waitFor } from "./testutil.ts";
import type { Socket } from "node:net";

const host = "127.0.0.1";

function openSocket(port: number) {
  return new Promise<Socket>((resolve, reject) => {
    const socket = connect({ host, port });

    socket.once("connect", () => resolve(socket));
    socket.once("error", reject);
  });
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

    assert.equal(server.size, 1);
    assert.equal(server.connections.length, 1);
    assert.equal(server.connections[0], accepted);

    const offline = new Promise<Socket>((resolve) => {
      server.events.once("offline", resolve);
    });

    client.destroy();

    assert.equal(await offline, accepted);
    assert.equal(server.size, 0);

    server.close();
  });

  test("close stops listening and drops every connection", async () => {
    const server = new TcpServer(host, 0, createEpoch());
    const accepted: Socket[] = [];

    server.events.on("online", (socket) => accepted.push(socket));

    await server.listen();

    const first = await openSocket(server.port);
    const second = await openSocket(server.port);

    await waitFor(() => server.size === 2);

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

    assert.equal(server.size, 0);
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
  });
});
