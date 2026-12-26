/*
 * linkws.test.ts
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
import { WebSocket as WsWebSocket, WebSocketServer } from "ws";
import { createEpoch } from "./epoch.ts";
import { LinkWs } from "./linkws.ts";
import { encode, maxEnvelopeSize } from "./codec.ts";
import { frame } from "./frame.ts";
import { waitFor } from "./testutil.ts";
import type { AddressInfo } from "node:net";
import type { Envelope } from "./envelope.ts";
import type { SwarmError } from "./errors.ts";

const host = "127.0.0.1";
const highWater = maxEnvelopeSize * 2;

function createPair() {
  return new Promise<{
    server: WebSocketServer;
    socket: WsWebSocket;
    peer: WsWebSocket;
  }>((resolve) => {
    const server = new WebSocketServer({ host, port: 0 });
    const accepted = new Promise<WsWebSocket>((resolve) =>
      server.once("connection", resolve),
    );

    server.once("listening", () => {
      const port = (server.address() as AddressInfo).port;
      const socket = new WsWebSocket(`ws://${host}:${port}`);

      socket.once("open", async () => {
        resolve({ server, socket, peer: await accepted });
      });
    });
  });
}

function fakeSocket() {
  const handlers = new Map<string, Set<(event: unknown) => void>>();
  const socket = {
    binaryType: "blob",
    bufferedAmount: 0,
    sent: [] as Uint8Array[],
    closed: false,
    addEventListener(type: string, handler: (event: unknown) => void) {
      const set = handlers.get(type) ?? new Set();

      set.add(handler);
      handlers.set(type, set);
    },
    removeEventListener(type: string, handler: (event: unknown) => void) {
      handlers.get(type)?.delete(handler);
    },
    send(payload: Uint8Array) {
      socket.sent.push(payload);
      socket.bufferedAmount += payload.byteLength;
    },
    close() {
      socket.closed = true;
    },
    emit(type: string, event?: unknown) {
      for (const handler of [...(handlers.get(type) ?? [])]) {
        handler(event);
      }
    },
  };

  return socket;
}

function pubsEnvelope(data: unknown): Envelope {
  return {
    t: "pubs",
    items: [
      {
        t: "pub",
        seq: 1,
        ttl: 8,
        from: "client-node",
        origin: "client-node",
        topic: "news",
        data,
      },
    ],
  };
}

describe("LinkWS", () => {
  test("sends envelopes over a socket", async (t) => {
    const { server, socket, peer } = await createPair();
    const client = new LinkWs(
      socket as unknown as WebSocket,
      "client-node",
      createEpoch(),
      true,
    );
    const remote = new LinkWs(
      peer as unknown as WebSocket,
      "peer-node",
      createEpoch(),
      true,
    );
    const received: Envelope[] = [];

    remote.events.on("envelope", (message) => received.push(message));

    t.after(() => {
      client.close();
      remote.close();
      server.close();
    });

    client.send(frame(pubsEnvelope(1)));
    client.send(frame(pubsEnvelope(2)));

    await waitFor(() => received.length === 2);

    assert.deepEqual(received, [pubsEnvelope(1), pubsEnvelope(2)]);
  });

  test("emits close once when the peer closes", async (t) => {
    const { server, socket, peer } = await createPair();
    const client = new LinkWs(
      socket as unknown as WebSocket,
      "client-node",
      createEpoch(),
      true,
    );
    let closes = 0;

    client.events.on("close", () => {
      closes += 1;
    });

    t.after(() => {
      client.close();
      peer.terminate();
      server.close();
    });

    peer.terminate();

    await waitFor(() => closes === 1);
    await new Promise<void>((resolve) => setTimeout(resolve, 20));

    assert.equal(closes, 1);
  });

  test("sends consecutive frames while bufferedAmount stays below the high-water mark", (t) => {
    const socket = fakeSocket();
    const link = new LinkWs(
      socket as unknown as WebSocket,
      "client-node",
      createEpoch(),
      false,
    );
    const small = frame(pubsEnvelope("x".repeat(1024)));
    const chunk = frame(pubsEnvelope("x".repeat(32 * 1024)));

    t.after(() => link.close());

    for (let i = 0; i < 500; i += 1) {
      assert.equal(link.send(small), true);
    }

    for (let i = 0; i < 600; i += 1) {
      assert.equal(link.send(chunk), true);
    }

    assert.equal(socket.sent.length, 1100);
    assert.ok(socket.bufferedAmount > maxEnvelopeSize);
    assert.equal(link.writable, true);
  });

  test("rejects a send past the high-water mark and drains below it", async (t) => {
    const socket = fakeSocket();
    const link = new LinkWs(
      socket as unknown as WebSocket,
      "client-node",
      createEpoch(),
      false,
    );
    const item = frame(pubsEnvelope(1));
    const size = item.bytes().byteLength;
    let drains = 0;

    t.after(() => link.close());

    link.events.on("drain", () => (drains += 1));

    socket.bufferedAmount = highWater;
    assert.equal(link.writable, false);

    socket.bufferedAmount = highWater - size + 1;
    assert.equal(link.writable, true);
    assert.equal(link.send(item), false);
    assert.equal(socket.sent.length, 0);
    assert.equal(drains, 0);

    socket.bufferedAmount = highWater - size - 1;
    assert.equal(await waitFor(() => drains === 1), true);
    assert.equal(link.writable, true);
    assert.equal(link.send(item), true);
    assert.equal(socket.sent.length, 1);

    socket.bufferedAmount = highWater - size;
    assert.equal(link.send(item), true);
    assert.equal(socket.bufferedAmount, highWater);

    socket.bufferedAmount = highWater - 1;
    assert.equal(await waitFor(() => drains === 2), true);

    socket.bufferedAmount = highWater;
    assert.equal(link.send(item), false);
    link.close();

    await new Promise<void>((resolve) => setTimeout(resolve, 30));

    assert.equal(drains, 2);
    assert.equal(socket.closed, true);
  });

  test("waits for enough space when a frame is rejected below the high-water mark", async (t) => {
    const sent: Uint8Array[] = [];
    const socket = {
      bufferedAmount: 0,
      binaryType: "arraybuffer",
      send(payload: Uint8Array) {
        sent.push(payload);
      },
      addEventListener() {},
      removeEventListener() {},
      close() {},
    };
    const link = new LinkWs(
      socket as unknown as WebSocket,
      "client-node",
      createEpoch(),
      false,
    );
    const item = frame(pubsEnvelope("x".repeat(15 * 1024 * 1024)));
    const size = item.bytes().byteLength;
    let drains = 0;

    t.after(() => link.close());

    link.events.on("drain", () => (drains += 1));

    socket.bufferedAmount = highWater - size + 1;
    assert.equal(link.writable, true);
    assert.equal(link.send(item), false);
    assert.equal(sent.length, 0);
    assert.equal(link.send(item), false);
    assert.equal(sent.length, 0);

    await new Promise<void>((resolve) => setTimeout(resolve, 130));

    assert.equal(drains, 0);

    socket.bufferedAmount = highWater - size - 1;
    assert.equal(await waitFor(() => drains === 1), true);
    assert.equal(link.send(item), true);
    assert.equal(sent.length, 1);
  });

  test("rejects a frame above the protocol envelope limit", (t) => {
    const socket = fakeSocket();
    const link = new LinkWs(
      socket as unknown as WebSocket,
      "client-node",
      createEpoch(),
      true,
    );

    t.after(() => link.close());

    assert.throws(
      () => link.send(frame(pubsEnvelope("x".repeat(maxEnvelopeSize + 1)))),
      (err: SwarmError) =>
        err.code === "ENVELOPE_INVALID" &&
        err.kind === "failed" &&
        err.message === "envelope is too large",
    );
    assert.equal(socket.sent.length, 0);
  });

  test("ignores a send once an ancestor epoch ends", async (t) => {
    const socket = fakeSocket();
    const root = createEpoch();
    const link = new LinkWs(
      socket as unknown as WebSocket,
      "client-node",
      root.child(),
      true,
    );
    const received: Envelope[] = [];
    let drains = 0;

    t.after(() => link.close());

    link.events.on("envelope", (message) => received.push(message));
    link.events.on("drain", () => (drains += 1));

    socket.bufferedAmount = highWater;
    assert.equal(link.send(frame(pubsEnvelope(1))), false);

    root.abort();
    link.send(frame(pubsEnvelope(1)));
    socket.emit("message", { data: encode(pubsEnvelope(1)) });

    await new Promise<void>((resolve) => setTimeout(resolve, 30));

    assert.deepEqual(socket.sent, []);
    assert.deepEqual(received, []);
    assert.equal(drains, 0);
  });

  test("ignores a send after close", async (t) => {
    const { server, socket, peer } = await createPair();
    const client = new LinkWs(
      socket as unknown as WebSocket,
      "client-node",
      createEpoch(),
      true,
    );

    t.after(() => {
      peer.terminate();
      server.close();
    });

    client.close();

    assert.doesNotThrow(() => {
      client.send(frame(pubsEnvelope(1)));
    });
  });

  test("merges fragmented frames", () => {
    const socket = fakeSocket();
    const link = new LinkWs(
      socket as unknown as WebSocket,
      "client-node",
      createEpoch(),
      true,
    );
    const received: Envelope[] = [];
    const bytes = encode(pubsEnvelope(1));

    link.events.on("envelope", (message) => received.push(message));

    socket.emit("message", { data: [bytes.slice(0, 2), bytes.slice(2)] });

    assert.deepEqual(received, [pubsEnvelope(1)]);
  });

  test("ignores text and malformed frames", () => {
    const socket = fakeSocket();
    const link = new LinkWs(
      socket as unknown as WebSocket,
      "client-node",
      createEpoch(),
      true,
    );
    const received: Envelope[] = [];
    const dropped: SwarmError[] = [];

    link.events.on("envelope", (message) => received.push(message));
    link.events.on("drop", (error) => dropped.push(error));

    socket.emit("message", { data: "text" });
    socket.emit("message", { data: new Uint8Array([0xc1]) });
    socket.emit("message", {});

    assert.deepEqual(received, []);
    assert.deepEqual(
      dropped.map((error) => error.code),
      ["FRAME_DROPPED", "FRAME_DROPPED", "FRAME_DROPPED"],
    );
  });

  test("ignores frames once closed", () => {
    const socket = fakeSocket();
    const link = new LinkWs(
      socket as unknown as WebSocket,
      "client-node",
      createEpoch(),
      true,
    );
    const received: Envelope[] = [];

    link.events.on("envelope", (message) => received.push(message));

    link.close();
    socket.emit("message", { data: encode(pubsEnvelope(1)) });

    assert.deepEqual(received, []);
  });

  test("closes the link when the socket errors", () => {
    const socket = fakeSocket();
    const link = new LinkWs(
      socket as unknown as WebSocket,
      "client-node",
      createEpoch(),
      true,
    );
    let closes = 0;

    link.events.on("close", () => {
      closes += 1;
    });

    socket.emit("error");

    assert.equal(closes, 1);
    assert.equal(socket.closed, true);

    socket.emit("error");

    assert.equal(closes, 1);
  });
});
