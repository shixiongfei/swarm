/*
 * streamclient.test.ts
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
import { createEpoch } from "./epoch.ts";
import { SwarmError } from "./errors.ts";
import { StreamClient } from "./streamclient.ts";
import { TcpServer } from "./tcpserver.ts";
import { waitFor } from "./testutil.ts";
import type { Socket } from "node:net";

const host = "127.0.0.1";

describe("StreamClient", () => {
  test("connect emits online and close emits offline", async () => {
    const server = new TcpServer(host, 0, createEpoch());

    await server.listen();

    const client = new StreamClient(
      { host, port: server.port },
      createEpoch(),
      {},
    );
    const online = new Promise<Socket>((resolve) => {
      client.events.once("online", resolve);
    });
    const offline = new Promise<Socket>((resolve) => {
      client.events.once("offline", resolve);
    });

    await client.connect();

    const socket = await online;

    assert.equal(client.socket, socket);

    client.close();

    assert.equal(await offline, socket);
    assert.equal(client.socket, undefined);

    server.close();
  });

  test("reconnects after an unexpected disconnect", async () => {
    const server = new TcpServer(host, 0, createEpoch());
    const accepted: Socket[] = [];

    server.events.on("online", (socket) => accepted.push(socket));

    await server.listen();

    const client = new StreamClient(
      { host, port: server.port },
      createEpoch(),
      {
        retryDelay: 10,
        maxRetryDelay: 20,
      },
    );

    const online: Socket[] = [];

    client.events.on("online", (socket) => online.push(socket));

    await client.connect();
    await waitFor(() => accepted.length === 1);

    const offline = new Promise<void>((resolve) => {
      client.events.once("offline", () => resolve());
    });
    const reconnected = new Promise<Socket>((resolve) => {
      client.events.once("online", resolve);
    });

    accepted[0].destroy();

    await offline;

    const socket = await reconnected;

    assert.equal(online.length, 2);
    assert.equal(client.socket, socket);

    client.close();
    server.close();
  });

  test("close stops reconnect", async () => {
    const server = new TcpServer(host, 0, createEpoch());
    const accepted: Socket[] = [];

    server.events.on("online", (socket) => accepted.push(socket));

    await server.listen();

    const client = new StreamClient(
      { host, port: server.port },
      createEpoch(),
      {
        retryDelay: 10,
      },
    );

    await client.connect();
    await waitFor(() => accepted.length === 1);

    const offline = new Promise<void>((resolve) => {
      client.events.once("offline", () => resolve());
    });

    accepted[0].destroy();

    await offline;

    client.close();

    await new Promise<void>((resolve) => setTimeout(resolve, 30));

    assert.equal(accepted.length, 1);

    server.close();
  });

  test("connect rejects when the server is unavailable", async () => {
    const server = new TcpServer(host, 0, createEpoch());

    await server.listen();

    const port = server.port;

    server.close();

    const client = new StreamClient({ host, port }, createEpoch(), {});

    await assert.rejects(
      () => client.connect(),
      (error: unknown) =>
        error instanceof SwarmError && error.kind === "failed",
    );

    client.close();
  });
});
