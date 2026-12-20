/*
 * wsserver.test.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createServer as createHttpServer } from "node:http";
import { describe, test } from "node:test";
import { WebSocket } from "ws";
import { createEpoch } from "./epoch.ts";
import { SwarmError } from "./errors.ts";
import { WsServer } from "./wsserver.ts";
import { waitFor, within } from "./testutil.ts";
import type { AddressInfo } from "node:net";

const host = "127.0.0.1";

function openSocket(port: number, path = "/") {
  return new Promise<WebSocket>((resolve, reject) => {
    const socket = new WebSocket(`ws://${host}:${port}${path}`);

    socket.once("open", () => resolve(socket));
    socket.once("error", reject);
  });
}

describe("WsServer", () => {
  test("accept emits online and tracks the connection", async () => {
    const server = new WsServer(host, 0, createEpoch());
    const online = new Promise<WebSocket>((resolve) => {
      server.events.once("online", resolve);
    });

    await server.listen();

    assert.notEqual(server.port, 0);

    const client = await openSocket(server.port);
    const accepted = await online;

    const offline = new Promise<WebSocket>((resolve) => {
      server.events.once("offline", resolve);
    });

    client.terminate();

    assert.equal(await offline, accepted);

    server.close();
  });

  test("attaches to an existing http server on a path", async (t) => {
    const http = createHttpServer((_request, response) => response.end("ok"));
    const port = await new Promise<number>((resolve) => {
      http.listen(0, host, () => resolve((http.address() as AddressInfo).port));
    });
    const server = new WsServer(host, 0, createEpoch(), {
      server: http,
      path: "/swarm",
    });
    const online = new Promise<WebSocket>((resolve) => {
      server.events.once("online", resolve);
    });

    t.after(() => {
      server.close();
      http.close();
    });

    await server.listen();

    assert.equal(server.port, port);
    assert.equal(server.host, host);

    assert.throws(
      () =>
        new WsServer(host, 0, createEpoch(), {
          server: http,
          path: "/swarm",
        }),
      (error: unknown) =>
        error instanceof SwarmError &&
        error.kind === "rejected" &&
        error.message === "websocket path is already registered",
    );
    assert.equal(http.listenerCount("upgrade"), 1);

    const client = await openSocket(port, "/swarm");
    const accepted = await online;

    assert.ok(accepted);

    await assert.rejects(() => openSocket(port, "/other"));

    server.close();
    client.terminate();

    assert.equal(http.listening, true);
  });

  test("closes an unmatched path when servers share an http server", async (t) => {
    const http = createHttpServer((_request, response) => response.end("ok"));
    const port = await new Promise<number>((resolve) => {
      http.listen(0, host, () => resolve((http.address() as AddressInfo).port));
    });
    const alpha = new WsServer(host, 0, createEpoch(), {
      server: http,
      path: "/alpha",
    });
    const beta = new WsServer(host, 0, createEpoch(), {
      server: http,
      path: "/beta",
    });

    t.after(() => {
      alpha.close();
      beta.close();
      http.close();
    });

    await alpha.listen();
    await beta.listen();

    const alphaOnline: WebSocket[] = [];
    const betaOnline: WebSocket[] = [];

    alpha.events.on("online", (socket) => alphaOnline.push(socket));
    beta.events.on("online", (socket) => betaOnline.push(socket));

    const first = await openSocket(port, "/alpha");
    const second = await openSocket(port, "/beta");

    await waitFor(() => alphaOnline.length === 1 && betaOnline.length === 1);

    first.terminate();
    second.terminate();

    const outcome = await within(
      openSocket(port, "/gamma").then(
        () => "open",
        () => "rejected",
      ),
      1000,
    );

    assert.equal(outcome, "rejected");
    assert.equal(http.listenerCount("upgrade"), 1);
  });

  test("listen rejects when the attached http server is not listening", async () => {
    const http = createHttpServer();
    const server = new WsServer(host, 0, createEpoch(), { server: http });

    await assert.rejects(
      () => server.listen(),
      (error: unknown) =>
        error instanceof SwarmError && error.kind === "rejected",
    );

    server.close();
  });

  test("close stops listening and drops every connection", async () => {
    const server = new WsServer(host, 0, createEpoch());
    const accepted: WebSocket[] = [];

    server.events.on("online", (socket) => accepted.push(socket));

    await server.listen();

    const first = await openSocket(server.port);
    const second = await openSocket(server.port);

    await waitFor(() => accepted.length === 2);

    const closed = Promise.all([
      new Promise<void>((resolve) => first.once("close", () => resolve())),
      new Promise<void>((resolve) => second.once("close", () => resolve())),
    ]);

    const offline: WebSocket[] = [];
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

  test("destroy terminates a socket that is already closing", () => {
    const server = new WsServer(host, 0, createEpoch());
    let terminated = false;

    (server as unknown as { destroy(socket: unknown): void }).destroy({
      readyState: WebSocket.CLOSING,
      terminate: () => (terminated = true),
    });

    server.close();

    assert.equal(terminated, true);
  });

  test("close leaves a socket that is already closing to the peer", () => {
    const server = new WsServer(host, 0, createEpoch());
    const socket = {
      readyState: WebSocket.CLOSING,
      terminate: () => assert.fail("terminated a closing socket"),
    };
    const offline: unknown[] = [];

    (server as unknown as { accept(socket: unknown): void }).accept(socket);
    server.events.on("offline", (dropped) => offline.push(dropped));

    server.close();

    assert.deepEqual(offline, [socket]);
  });

  test("listen rejects when the port is already in use", async () => {
    const first = new WsServer(host, 0, createEpoch());

    await first.listen();

    const second = new WsServer(host, first.port, createEpoch());

    await assert.rejects(
      () => second.listen(),
      (error: unknown) =>
        error instanceof SwarmError && error.kind === "failed",
    );

    first.close();
    second.close();
  });

  test("a throwing event handler crashes the process", () => {
    const script = `
import { WsServer } from "./wsserver.ts";
import { WsClient } from "./wsclient.ts";
import { createEpoch } from "./epoch.ts";

const server = new WsServer("127.0.0.1", 0, createEpoch());

server.events.on("online", () => {
  throw new Error("boom-server");
});

await server.listen();

const client = new WsClient(\`ws://127.0.0.1:\${server.port}\`, createEpoch(), {
  reconnect: false,
});

await client.connect();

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
    assert.match(result.stderr, /boom-server/);
    assert.doesNotMatch(result.stdout, /survived/);
  });
});
