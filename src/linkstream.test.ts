/*
 * linkstream.test.ts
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
import { LinkStream } from "./linkstream.ts";
import { decode, encode, maxEnvelopeSize } from "./codec.ts";
import { frame } from "./frame.ts";
import { waitFor } from "./testutil.ts";
import type { AddressInfo, Server, Socket } from "node:net";
import type { Envelope } from "./envelope.ts";
import type { SwarmError } from "./errors.ts";

const host = "127.0.0.1";

function packet(envelope: Envelope) {
  const payload = encode(envelope);
  const bytes = new Uint8Array(4 + payload.byteLength);

  new DataView(bytes.buffer).setUint32(0, payload.byteLength, false);
  bytes.set(payload, 4);

  return bytes;
}

function createPair() {
  return new Promise<{ server: Server; socket: Socket; peer: Socket }>(
    (resolve) => {
      const server = createServer();

      server.listen(0, host, () => {
        const port = (server.address() as AddressInfo).port;
        const accepted = new Promise<Socket>((resolve) =>
          server.once("connection", resolve),
        );
        const socket = connect({ port, host });
        const connected = new Promise<void>((resolve) =>
          socket.once("connect", resolve),
        );

        Promise.all([accepted, connected]).then(([peer]) =>
          resolve({ server, socket, peer }),
        );
      });
    },
  );
}

const pubs = (data: unknown, from = "client-node") => ({
  t: "pubs" as const,
  items: [
    {
      t: "pub" as const,
      seq: 1,
      ttl: 8,
      from,
      origin: from,
      topic: "news",
      data,
    },
  ],
});

describe("LinkStream", () => {
  test("sends envelopes over a socket", async (t) => {
    const { server, socket, peer } = await createPair();
    const client = new LinkStream(socket, "client-node", createEpoch());
    const remote = new LinkStream(peer, "peer-node", createEpoch());
    const received: Envelope[] = [];

    remote.events.on("envelope", (message) => received.push(message));

    t.after(() => {
      client.close();
      remote.close();
      server.close();
    });

    client.send(frame(pubs(1)));
    client.send(frame(pubs(2)));

    await waitFor(() => received.length === 2);

    assert.deepEqual(received, [pubs(1), pubs(2)]);
  });

  test("sends a payload that spans every header byte", async (t) => {
    const { server, socket, peer } = await createPair();
    const client = new LinkStream(socket, "client-node", createEpoch());
    const remote = new LinkStream(peer, "peer-node", createEpoch());
    const received: Envelope[] = [];
    const envelope = pubs("a".repeat(70000));

    remote.events.on("envelope", (message) => received.push(message));

    t.after(() => {
      client.close();
      remote.close();
      server.close();
    });

    client.send(frame(envelope));

    await waitFor(() => received.length === 1);

    assert.deepEqual(received, [envelope]);
  });

  test("decodes a frame split across chunks", async (t) => {
    const { server, socket, peer } = await createPair();
    const remote = new LinkStream(peer, "peer-node", createEpoch());
    const received: Envelope[] = [];

    remote.events.on("envelope", (message) => received.push(message));

    t.after(() => {
      socket.destroy();
      remote.close();
      server.close();
    });

    const envelope: Envelope = {
      t: "call",
      id: "call-1",
      from: "client-node",
      to: "peer-node",
      service: "math",
      method: "add",
      args: [1, 2],
    };
    const payload = encode(envelope);
    const header = new Uint8Array(4);

    new DataView(header.buffer).setUint32(0, payload.byteLength, false);

    socket.write(header);
    socket.write(payload.subarray(0, 2));

    await new Promise<void>((resolve) => setTimeout(resolve, 10));

    socket.write(payload.subarray(2));

    await waitFor(() => received.length === 1);

    assert.deepEqual(received[0], envelope);
  });

  test("decodes a whole frame followed by a partial frame", async (t) => {
    const { server, socket, peer } = await createPair();
    const remote = new LinkStream(peer, "peer-node", createEpoch());
    const received: Envelope[] = [];

    remote.events.on("envelope", (message) => received.push(message));

    t.after(() => {
      socket.destroy();
      remote.close();
      server.close();
    });

    const first: Envelope = pubs(1);
    const second: Envelope = pubs(2);
    const firstFrame = packet(first);
    const secondFrame = packet(second);
    const combined = new Uint8Array(
      firstFrame.byteLength + secondFrame.byteLength,
    );

    combined.set(firstFrame, 0);
    combined.set(secondFrame, firstFrame.byteLength);

    socket.write(combined.subarray(0, combined.byteLength - 2));

    await waitFor(() => received.length === 1);

    socket.write(combined.subarray(combined.byteLength - 2));

    await waitFor(() => received.length === 2);

    assert.deepEqual(received, [first, second]);

    const handlers = new Map<string, (arg?: unknown) => void>();
    const stub = {
      remoteAddress: "127.0.0.1",
      setNoDelay() {},
      on(type: string, handler: (arg?: unknown) => void) {
        handlers.set(type, handler);
      },
      once() {},
      off() {},
      write() {
        return true;
      },
      end() {},
      destroy() {},
    } as unknown as Socket;
    const client = new LinkStream(stub, "client-node", createEpoch());
    const buffered: Envelope[] = [];
    const split = firstFrame.byteLength + 9;

    t.after(() => client.close());

    client.events.on("envelope", (message) => buffered.push(message));
    handlers.get("data")?.(combined.subarray(0, split));

    assert.deepEqual(buffered, [first]);

    handlers.get("data")?.(combined.subarray(split));

    assert.deepEqual(buffered, [first, second]);
  });

  test("closes on an invalid frame header and drops malformed frames", async (t) => {
    const overLimit = new Uint8Array(4);

    new DataView(overLimit.buffer).setUint32(0, maxEnvelopeSize + 1, false);

    for (const header of [overLimit, new Uint8Array([0xff, 0xff, 0xff, 0xff])]) {
      const { server, socket, peer } = await createPair();
      const remote = new LinkStream(peer, "peer-node", createEpoch());
      let closes = 0;

      remote.events.on("close", () => {
        closes += 1;
      });

      t.after(() => {
        socket.destroy();
        server.close();
      });

      socket.write(header);

      await waitFor(() => closes === 1);
    }

    const handlers = new Map<string, (arg?: unknown) => void>();
    const stub = {
      remoteAddress: "127.0.0.1",
      setNoDelay() {},
      on(type: string, handler: (arg?: unknown) => void) {
        handlers.set(type, handler);
      },
      once() {},
      off() {},
      write() {
        return true;
      },
      end() {},
      destroy() {},
    } as unknown as Socket;
    const link = new LinkStream(stub, "client-node", createEpoch());
    const dropped: SwarmError[] = [];
    const received: Envelope[] = [];
    let closes = 0;

    t.after(() => link.close());
    link.events.on("drop", (error) => dropped.push(error));
    link.events.on("envelope", (message) => received.push(message));
    link.events.on("close", () => {
      closes += 1;
    });

    handlers.get("data")?.(new Uint8Array([0, 0, 0, 1, 0xc1]));
    handlers.get("data")?.(packet(pubs(3)));

    assert.equal(dropped.length, 1);
    assert.equal(closes, 0);
    assert.deepEqual(received, [pubs(3)]);
  });

  test("emits close once when the peer closes", async (t) => {
    const { server, socket, peer } = await createPair();
    const client = new LinkStream(socket, "client-node", createEpoch());
    let closes = 0;

    client.events.on("close", () => {
      closes += 1;
    });

    t.after(() => {
      client.close();
      peer.destroy();
      server.close();
    });

    peer.destroy();

    await waitFor(() => closes === 1);
    await new Promise<void>((resolve) => setTimeout(resolve, 20));

    assert.equal(closes, 1);

    const handlers = new Map<string, (arg?: unknown) => void>();
    const stub = {
      remoteAddress: "127.0.0.1",
      setNoDelay() {},
      on(type: string, handler: (arg?: unknown) => void) {
        handlers.set(type, handler);
      },
      once() {},
      off() {},
      write() {
        return true;
      },
      end() {},
      destroy() {},
    } as unknown as Socket;
    const failed = new LinkStream(stub, "client-node", createEpoch());
    let errorCloses = 0;

    t.after(() => failed.close());
    failed.events.on("close", () => {
      errorCloses += 1;
    });

    handlers.get("error")?.();

    assert.equal(errorCloses, 1);
  });

  test("ignores a send once an ancestor epoch ends", (t) => {
    const written: unknown[] = [];
    const handlers = new Map<string, (arg?: unknown) => void>();
    const socket = {
      remoteAddress: "127.0.0.1",
      setNoDelay() {},
      on(type: string, handler: (arg?: unknown) => void) {
        handlers.set(type, handler);
      },
      once() {},
      off() {},
      write() {
        written.push(1);
        return true;
      },
      end() {},
      destroy() {},
    } as unknown as Socket;
    const root = createEpoch();
    const link = new LinkStream(socket, "client-node", root.child());
    const received: Envelope[] = [];
    let drains = 0;

    t.after(() => link.close());

    link.events.on("envelope", (message) => received.push(message));
    link.events.on("drain", () => (drains += 1));

    root.abort();
    link.send(frame({ t: "ping", from: "client-node" }));
    handlers.get("data")?.(packet(pubs(1)));
    handlers.get("drain")?.();

    assert.equal(written.length, 0);
    assert.deepEqual(received, []);
    assert.equal(drains, 0);
  });

  test("decodes a small frame after a large payload", async (t) => {
    const small = pubs(2);

    for (const boundary of ["split", "maximum"] as const) {
      const { server, socket, peer } = await createPair();
      const remote = new LinkStream(peer, "peer-node", createEpoch());
      const received: Envelope[] = [];
      let closes = 0;

      remote.events.on("envelope", (message) => received.push(message));
      remote.events.on("close", () => {
        closes += 1;
      });

      t.after(() => {
        socket.destroy();
        remote.close();
        server.close();
      });

      let large = pubs("a".repeat(1024 * 1024));

      if (boundary === "maximum") {
        large = pubs("");
        let size = maxEnvelopeSize - 1024;

        for (let i = 0; i < 8; i += 1) {
          large.items[0].data = "a".repeat(size);

          const length = encode(large).byteLength;

          if (length === maxEnvelopeSize) {
            break;
          }

          size += maxEnvelopeSize - length;
        }

        assert.equal(encode(large).byteLength, maxEnvelopeSize);

        const largeFrame = packet(large);
        const smallFrame = packet(small);
        const tail = new Uint8Array(1 + smallFrame.byteLength);

        tail.set(largeFrame.subarray(largeFrame.byteLength - 1));
        tail.set(smallFrame, 1);

        socket.write(largeFrame.subarray(0, largeFrame.byteLength - 1));

        await new Promise<void>((resolve) => setTimeout(resolve, 50));

        socket.write(tail);
      } else {
        socket.write(packet(large));
        socket.write(packet(small));
      }

      await waitFor(() => received.length === 2);

      assert.deepEqual(received, [large, small]);
      assert.equal(closes, 0);
    }
  });

  test("rejects a send while the socket is backed up and drains later", (t) => {
    const written: Envelope[] = [];
    let onDrain: (() => void) | undefined;
    let accepting = true;
    let drains = 0;

    const socket = {
      remoteAddress: "127.0.0.1",
      setNoDelay() {},
      on(event: string, handler: () => void) {
        if (event === "drain") {
          onDrain = handler;
        }
      },
      once() {},
      off() {},
      write(bytes: Uint8Array) {
        written.push(decode(bytes.subarray(4))!);
        return accepting;
      },
      end() {},
      destroy() {},
    } as unknown as Socket;

    const link = new LinkStream(socket, "client-node", createEpoch());

    t.after(() => link.close());
    link.events.on("drain", () => (drains += 1));

    accepting = false;
    assert.equal(link.send(frame({ t: "ping", from: "client-node" })), true);
    assert.equal(link.writable, false);
    assert.equal(link.send(frame({ t: "pong", from: "client-node" })), false);
    assert.equal(written.length, 1);
    assert.equal(drains, 0);

    accepting = true;
    onDrain?.();

    assert.equal(link.writable, true);
    assert.equal(drains, 1);
    assert.equal(link.send(frame({ t: "pong", from: "client-node" })), true);
    assert.deepEqual(
      written.map((message) => message.t),
      ["ping", "pong"],
    );
  });

  test("rejects a frame above the protocol envelope limit", (t) => {
    const socket = {
      remoteAddress: "127.0.0.1",
      setNoDelay() {},
      on() {},
      once() {},
      off() {},
      write() {
        return true;
      },
      end() {},
      destroy() {},
    } as unknown as Socket;

    const link = new LinkStream(socket, "client-node", createEpoch());

    t.after(() => link.close());

    assert.throws(
      () => link.send(frame(pubs("a".repeat(maxEnvelopeSize + 1)))),
      (err: SwarmError) => err.code === "ENVELOPE_INVALID",
    );
  });

  test("close ends the socket without buffering frames", (t) => {
    const written: Uint8Array[] = [];
    let ended = 0;
    let destroyed = 0;

    const socket = {
      remoteAddress: "127.0.0.1",
      setNoDelay() {},
      on() {},
      once() {},
      off() {},
      write(bytes: Uint8Array) {
        written.push(bytes);
        return false;
      },
      end() {
        ended += 1;
      },
      destroy() {
        destroyed += 1;
      },
    } as unknown as Socket;

    const link = new LinkStream(socket, "client-node", createEpoch());

    t.after(() => link.close());

    link.send(frame({ t: "bye", from: "client-node" }));
    link.close();
    assert.doesNotThrow(() => {
      link.send(frame({ t: "ping", from: "client-node" }));
    });

    assert.equal(written.length, 1);
    assert.equal(ended, 1);
    assert.equal(destroyed, 0);
  });
});
