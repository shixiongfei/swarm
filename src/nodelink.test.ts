/*
 * nodelink.test.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import assert from "node:assert/strict";
import { describe, mock, test } from "node:test";
import { createEpoch } from "./epoch.ts";
import { Node } from "./node.ts";
import { NodeLink } from "./nodelink.ts";
import { Registry } from "./registry.ts";
import { NodeLocal } from "./nodelocal.ts";
import { Link } from "./link.ts";
import { pubsFrame } from "./frame.ts";
import { LinkPort } from "./linkport.ts";
import { SwarmError } from "./errors.ts";
import { protocolVersion } from "./envelope.ts";
import { maxEnvelopeSize } from "./codec.ts";
import { signToken } from "./token.ts";
import {
  instanceMeta,
  register,
  unregister,
  serve,
  waitFor,
  within,
} from "./testutil.ts";
import type { Frame } from "./frame.ts";
import type { Envelope } from "./envelope.ts";
import type { Provider } from "./nodelink.ts";
import type { Instance, WatchEvent } from "./registry.ts";

class StubLink extends Link {
  readonly transport = "socket";
  readonly local = true;
  readonly sent: Envelope[] = [];
  closed = false;
  congested = false;
  congestedType: Envelope["t"] | undefined;
  failNextSend = false;
  failSendType: Envelope["t"] | undefined;
  nextError: Error | undefined;

  constructor() {
    super("stub-node");
  }

  get writable() {
    return !this.congested;
  }

  send(frame: Frame) {
    const message = frame.message;

    if (this.failNextSend || this.failSendType === message.t) {
      this.failNextSend = false;
      throw this.nextError !== undefined ? this.nextError : new Error("boom");
    }

    if (this.congested || this.congestedType === message.t) {
      return false;
    }

    this.sent.push(message);

    return true;
  }

  close() {
    this.closed = true;
  }
}

class LocalProvider implements Provider {
  startedAt: number | undefined;

  private readonly local: NodeLocal;
  private readonly list: () => Instance[];

  constructor(local: NodeLocal, list: () => Instance[] = () => []) {
    this.local = local;
    this.list = list;
  }

  registrations() {
    return this.list();
  }

  invoke(
    service: string,
    method: string,
    args: unknown[],
    timeout?: number,
    _ttl?: number,
    source?: NodeLink,
    _target?: string,
    signal?: AbortSignal,
    startedAt?: number,
  ): unknown {
    this.startedAt = startedAt;

    return this.local.call(
      service,
      method,
      this.local.context(service, method, source, signal),
      args,
      timeout,
    );
  }

  publish(topic: string, data: unknown, origin: string) {
    this.local.publish(topic, data, origin);
  }
}

function attachStub(
  local: NodeLocal,
  options: {
    maxInboundTimeout?: number;
    passive?: false | "leaf" | "ghost";
  } = {},
  provider: Provider = new LocalProvider(local),
  registry: Registry = new Registry(createEpoch()),
) {
  const link = new StubLink();
  const nodeLink = new NodeLink(link, {
    epoch: createEpoch(),
    registry,
    provider,
    inbound: false,
    managed: true,
    cluster: "default",
    passive: options.passive === undefined ? false : options.passive,
    startup: 1,
    secret: "",
    heartbeatInterval: 15000,
    heartbeatTimeout: 45000,
    handshakeTimeout: 15000,
    maxInboundTimeout: options.maxInboundTimeout,
  });

  link.events.emit("envelope", {
    t: "hello",
    cluster: "default",
    from: "peer-node",
    version: protocolVersion,
    startup: 1,
    token: signToken("", "peer-node"),
  });

  nodeLink.adopt();

  return { link, nodeLink, provider, registry };
}

describe("handshake helpers", () => {
  test("a throwing link listener goes to the configured onError", () => {
    const reported: unknown[] = [];
    const nodeLink = new NodeLink(new StubLink(), {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(
        new NodeLocal("local-node", createEpoch(), new Registry(createEpoch())),
      ),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 15000,
      onError: (error) => reported.push(error),
    });

    nodeLink.events.on("close", () => {
      throw new Error("boom-close");
    });

    nodeLink.close();

    assert.deepEqual(
      reported.map((error) => (error as Error).message),
      ["boom-close"],
    );
  });

  test("rejects a peer from another cluster", () => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const link = new StubLink();
    const nodeLink = new NodeLink(link, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "local-cluster",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 15000,
    });

    link.events.emit("envelope", {
      t: "hello",
      cluster: "peer-cluster",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    assert.equal(nodeLink.closeCode, "CLUSTER_MISMATCH");
    assert.equal(link.closed, true);
    nodeLink.close();
  });

  test("carries the passive flag through the handshake", () => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const link = new StubLink();
    const nodeLink = new NodeLink(link, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: "ghost",
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 15000,
    });

    link.events.emit("envelope", {
      t: "hello",
      passive: "leaf",
      cluster: "default",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    const reply = link.sent.find((message) => message.t === "accept");

    assert.equal(nodeLink.peerPassive, "leaf");
    assert.equal(reply?.t === "accept" ? reply.passive : undefined, "ghost");

    nodeLink.close();
  });

  test("disposes the link when the handshake reply fails", () => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const link = new StubLink();
    const nodeLink = new NodeLink(link, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 50,
    });
    let closes = 0;

    nodeLink.events.on("close", () => (closes += 1));

    link.failNextSend = true;
    link.events.emit("envelope", {
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    assert.equal(closes, 1);
    assert.equal(link.closed, true);
    assert.equal(nodeLink.closeCode, "HANDSHAKE_FAILED");
  });

  test("fails the handshake when the link cannot take its first frame", () => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const link = new StubLink();
    const nodeLink = new NodeLink(link, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 50,
    });
    let closes = 0;

    nodeLink.events.on("close", () => (closes += 1));

    link.congested = true;

    assert.throws(
      () => nodeLink.hello(),
      (err: SwarmError) => err.code === "HANDSHAKE_FAILED",
    );

    assert.equal(closes, 1);
    assert.equal(link.closed, true);
    assert.equal(nodeLink.closeCode, "HANDSHAKE_FAILED");
  });

  test("retains and coalesces staged changes until the link drains", (t) => {
    const registry = new Registry(createEpoch());
    const local = new NodeLocal("local-node", createEpoch(), registry);
    const link = new StubLink();
    const nodeLink = new NodeLink(link, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local, () => registry.instances()),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 50,
    });
    let closes = 0;
    const dropped: SwarmError[] = [];

    register(local, "math", { run: () => 1 });
    nodeLink.events.on("close", () => (closes += 1));
    nodeLink.events.on("drop", (error) => dropped.push(error));

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    link.congestedType = "changes";

    link.events.emit("envelope", {
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    assert.equal(closes, 0);
    assert.equal(link.closed, false);
    assert.equal(
      link.sent.some((message) => message.t === "changes"),
      false,
    );

    link.congestedType = undefined;
    link.events.emit("drain");

    assert.equal(
      link.sent.some((message) => message.t === "changes"),
      true,
    );

    link.sent.length = 0;
    link.congested = true;
    nodeLink.stage({
      t: "up",
      from: "other-node",
      service: "math",
      meta: instanceMeta,
    });
    nodeLink.flushChanges();

    assert.equal(closes, 0);
    assert.equal(dropped.length, 0);
    assert.equal(nodeLink.outboxSize, 1);
    assert.equal(
      link.sent.filter((message) => message.t === "changes").length,
      0,
    );

    link.congested = false;
    link.events.emit("drain");

    assert.equal(
      link.sent.filter((message) => message.t === "changes").length,
      1,
    );
    assert.equal(nodeLink.outboxSize, 0);

    link.sent.length = 0;
    nodeLink.stage({
      t: "up",
      from: "other-node",
      service: "math",
      meta: instanceMeta,
    });
    nodeLink.stage({
      t: "down",
      from: "other-node",
      service: "math",
      meta: instanceMeta,
    });
    nodeLink.stage({
      t: "up",
      from: "other-node",
      service: "late",
      meta: { ...instanceMeta, startup: 2 },
    });

    assert.equal(nodeLink.outboxSize, 2);

    nodeLink.flushChanges();

    const frames = link.sent.filter((message) => message.t === "changes");

    assert.equal(frames.length, 1);
    assert.deepEqual(frames[0]?.t === "changes" ? frames[0].items : [], [
      {
        t: "down",
        from: "other-node",
        service: "math",
        meta: instanceMeta,
      },
      {
        t: "up",
        from: "other-node",
        service: "late",
        meta: { ...instanceMeta, startup: 2 },
      },
    ]);
  });

  test("announces a large registration set in several frames", () => {
    const registry = new Registry(createEpoch());
    const local = new NodeLocal("local-node", createEpoch(), registry);

    for (let i = 0; i < 9; i += 1) {
      register(local, `${i}${"x".repeat(3 * 1024 * 1024)}`, {});
    }

    const { link, nodeLink } = attachStub(
      local,
      {},
      new LocalProvider(local, () => registry.instances()),
    );
    const frames = link.sent.filter((message) => message.t === "changes");
    const items = frames.flatMap((message) =>
      message.t === "changes" ? message.items : [],
    );

    assert.ok(frames.length > 1);
    assert.equal(items.length, 9);
    assert.equal(
      frames.every(
        (message) => message.t === "changes" && message.items.length > 0,
      ),
      true,
    );

    const dropped: SwarmError[] = [];

    nodeLink.events.on("drop", (error) => dropped.push(error));
    nodeLink.stage({
      t: "up",
      from: "other-node",
      service: "h".repeat(maxEnvelopeSize + 1),
      meta: instanceMeta,
    });
    nodeLink.flushChanges();

    assert.equal(dropped.length, 1);
    assert.equal(dropped[0].code, "ENVELOPE_INVALID");
    assert.equal(nodeLink.outboxSize, 0);

    nodeLink.close();
    local.close();
  });

  test("does not leak an unhandled rejection when a failure reply is congested", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { link, nodeLink } = attachStub(local);
    const unhandled: unknown[] = [];
    const onUnhandled = (error: unknown) => unhandled.push(error);

    t.after(() => {
      process.off("unhandledRejection", onUnhandled);
      nodeLink.close();
      local.close();
    });

    process.on("unhandledRejection", onUnhandled);

    link.congested = true;

    link.events.emit("envelope", {
      t: "call",
      id: "call-1",
      from: "peer-node",
      to: "stub-node",
      service: "missing",
      method: "run",
      args: [],
    });

    await new Promise<void>((resolve) => setTimeout(resolve, 20));

    assert.deepEqual(unhandled, []);

    link.congested = false;
    link.failSendType = "error";
    link.nextError = new Error("boom");

    link.events.emit("envelope", {
      t: "call",
      id: "call-2",
      from: "peer-node",
      to: "stub-node",
      service: "missing",
      method: "run",
      args: [],
    });

    await new Promise<void>((resolve) => setTimeout(resolve, 20));

    assert.deepEqual(unhandled, []);
  });

  test("reports a reply that cannot be encoded", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { link, nodeLink } = attachStub(local);

    register(local, "echo", { run: () => 1 });

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    link.failNextSend = true;
    link.nextError = new SwarmError(
      "failed",
      "ENVELOPE_INVALID",
      "envelope is not encodable",
      false,
    );

    link.events.emit("envelope", {
      t: "call",
      id: "call-2",
      from: "peer-node",
      to: "stub-node",
      service: "echo",
      method: "run",
      args: [],
    });

    await new Promise<void>((resolve) => setTimeout(resolve, 20));

    const error = link.sent.find((message) => message.t === "error");

    assert.equal(
      error !== undefined && error.t === "error" ? error.code : undefined,
      "CLONE_FAILED",
    );
  });

  test("clamps the inbound timeout to the link configuration", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { link, nodeLink } = attachStub(local, { maxInboundTimeout: 20 });

    register(local, "slow", {
      run: () => new Promise<void>((resolve) => setTimeout(resolve, 200)),
    });

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    link.events.emit("envelope", {
      t: "call",
      id: "call-3",
      from: "peer-node",
      to: "stub-node",
      service: "slow",
      method: "run",
      args: [],
      timeout: 5000,
    });

    await new Promise<void>((resolve) => setTimeout(resolve, 80));

    const error = link.sent.find((message) => message.t === "error");

    assert.equal(
      error !== undefined && error.t === "error" ? error.kind : undefined,
      "timeout",
    );
  });

  test("applies the inbound timeout when a call carries no deadline", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { link, nodeLink } = attachStub(local, { maxInboundTimeout: 20 });

    register(local, "slow", {
      run: () => new Promise<void>((resolve) => setTimeout(resolve, 200)),
    });

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    link.events.emit("envelope", {
      t: "call",
      id: "call-4",
      from: "peer-node",
      to: "stub-node",
      service: "slow",
      method: "run",
      args: [],
    });

    await new Promise<void>((resolve) => setTimeout(resolve, 80));

    const error = link.sent.find((message) => message.t === "error");

    assert.equal(
      error !== undefined && error.t === "error" ? error.kind : undefined,
      "timeout",
    );
  });

  test("does not stage a change back to its origin", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { nodeLink } = attachStub(local);

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    nodeLink.stage({
      t: "up",
      from: "peer-node",
      service: "math",
      meta: instanceMeta,
    });

    assert.equal(nodeLink.outboxSize, 0);
  });

  test("skips a change the peer already knows when flushing", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const registry = new Registry(createEpoch());
    const { link, nodeLink } = attachStub(
      local,
      {},
      new LocalProvider(local),
      registry,
    );

    t.after(() => {
      nodeLink.close();
      local.close();
      registry.close();
    });

    registry.assert(nodeLink, "math", "other-node", instanceMeta);
    nodeLink.stage({
      t: "up",
      from: "other-node",
      service: "math",
      meta: instanceMeta,
    });

    assert.equal(nodeLink.outboxSize, 1);

    nodeLink.flushChanges();

    assert.equal(nodeLink.outboxSize, 0);
    assert.equal(
      link.sent.filter((message) => message.t === "changes").length,
      0,
    );
  });

  test("keeps the link when a pub frame is congested", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { link, nodeLink } = attachStub(local);
    const dropped: SwarmError[] = [];
    const pubFrame = pubsFrame([
      {
        t: "pub",
        seq: 1,
        ttl: 1,
        from: "stub-node",
        origin: "peer-node",
        topic: "news",
        data: 1,
      },
    ]);

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    nodeLink.events.on("drop", (error) => dropped.push(error));

    link.congested = true;

    nodeLink.notify(pubFrame);

    assert.equal(link.closed, false);
    assert.equal(dropped.length, 1);
    assert.equal(dropped[0].code, "CONGESTED");

    link.congested = false;
    link.failNextSend = true;
    link.nextError = new SwarmError(
      "failed",
      "ENVELOPE_INVALID",
      "frame is not encodable",
      false,
    );

    nodeLink.notify(pubFrame);

    assert.equal(link.closed, false);
    assert.equal(dropped.length, 2);
    assert.equal(dropped[1].code, "ENVELOPE_INVALID");

    link.failNextSend = true;
    link.nextError = Object.assign(new Error("clone"), {
      name: "DataCloneError",
    });

    nodeLink.notify(pubFrame);

    assert.equal(link.closed, false);
    assert.equal(dropped.length, 3);
    assert.equal(dropped[2].code, "CLONE_FAILED");

    link.failNextSend = true;
    link.nextError = "not an error" as unknown as Error;

    nodeLink.notify(pubFrame);

    assert.equal(link.closed, true);
    assert.equal(dropped.length, 3);

    nodeLink.notify(pubFrame);

    assert.equal(dropped.length, 3);
  });

  test("drops a state update that cannot be encoded", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { link, nodeLink } = attachStub(local);
    const dropped: SwarmError[] = [];

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    nodeLink.events.on("drop", (error) => dropped.push(error));

    link.failSendType = "changes";
    link.nextError = new SwarmError(
      "failed",
      "ENVELOPE_INVALID",
      "envelope is not encodable",
      false,
    );

    nodeLink.stage({
      t: "up",
      from: "other-node",
      service: "math",
      meta: instanceMeta,
    });
    nodeLink.flushChanges();

    assert.equal(link.closed, false);
    assert.equal(nodeLink.peerId, "peer-node");
    assert.equal(dropped.length, 1);
    assert.equal(dropped[0].code, "ENVELOPE_INVALID");
    assert.equal(nodeLink.outboxSize, 0);

    const pubFrame = pubsFrame([
      {
        t: "pub",
        seq: 1,
        ttl: 1,
        from: "stub-node",
        origin: "peer-node",
        topic: "news",
        data: 1,
      },
    ]);

    link.congested = true;

    assert.equal(nodeLink.publish(pubFrame), true);
    assert.equal(nodeLink.pendingSize, 1);

    link.congested = false;
    link.failSendType = "pubs";
    link.nextError = Object.assign(new Error("clone"), {
      name: "DataCloneError",
    });
    link.events.emit("drain");

    assert.equal(link.closed, false);
    assert.equal(nodeLink.pendingSize, 0);
    assert.equal(dropped.length, 2);
    assert.equal(dropped[1].code, "CLONE_FAILED");
  });

  test("closes the link after repeated send failures", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { link, nodeLink } = attachStub(local);
    const congested = new SwarmError(
      "failed",
      "CLOSED",
      "link is not writable",
      true,
    );

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    link.failNextSend = true;
    link.nextError = new Error("boom");

    assert.doesNotThrow(() => nodeLink.bye());
    assert.equal(link.closed, false);

    const fail = () => {
      link.failNextSend = true;
      link.nextError = congested;

      assert.throws(() =>
        nodeLink.publish(
          pubsFrame([
            {
              t: "pub",
              seq: 1,
              ttl: 1,
              from: "stub-node",
              origin: "peer-node",
              topic: "news",
              data: 1,
            },
          ]),
        ),
      );
    };

    fail();
    fail();

    assert.equal(link.closed, false);

    nodeLink.publish(
      pubsFrame([
        {
          t: "pub",
          seq: 2,
          ttl: 1,
          from: "stub-node",
          origin: "peer-node",
          topic: "news",
          data: 1,
        },
      ]),
    );

    fail();
    fail();

    assert.equal(link.closed, false);

    fail();

    assert.equal(link.closed, true);
    assert.equal(nodeLink.closeCode, "CLOSED");
  });
});
describe("NodeLink", () => {
  test("answers a heartbeat and measures the round trip", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const link = new StubLink();
    const nodeLink = new NodeLink(link, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 10,
      heartbeatTimeout: 5000,
      handshakeTimeout: 15000,
    });

    let alive = 0;

    nodeLink.events.on("alive", () => (alive += 1));

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    link.events.emit("envelope", {
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    assert.equal(nodeLink.latency, undefined);
    assert.equal(
      await waitFor(() => link.sent.some((message) => message.t === "ping")),
      true,
    );

    link.events.emit("envelope", { t: "ping", from: "peer-node" });

    assert.equal(alive, 1);
    assert.deepEqual(
      link.sent.find((message) => message.t === "pong"),
      { t: "pong", from: "stub-node" },
    );

    link.events.emit("envelope", { t: "pong", from: "peer-node" });

    assert.equal(alive, 2);
    assert.ok(Number.isFinite(nodeLink.latency));
  });

  test("emits bye and closes when the peer leaves", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { port1, port2 } = new MessageChannel();
    const events: string[] = [];
    const link = new NodeLink(
      new LinkPort(port1, "local-node", createEpoch()),
      {
        epoch: createEpoch(),
        registry: new Registry(createEpoch()),
        provider: new LocalProvider(local),
        inbound: false,
        managed: true,
        cluster: "default",
        passive: false,
        startup: 1,
        secret: "",
        heartbeatInterval: 15000,
        heartbeatTimeout: 45000,
        handshakeTimeout: 15000,
      },
    );

    link.events.on("bye", () => events.push("bye"));
    link.events.on("close", () => events.push("close"));

    t.after(() => {
      local.close();
      port2.close();
    });

    link.hello();
    port2.start();
    port2.postMessage({
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    while (link.peerId === undefined) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }

    port2.postMessage({ t: "bye", from: "peer-node" });

    while (events.length < 2) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }

    assert.deepEqual(events, ["bye", "close"]);
  });

  test("notifies its owner once when the link closes", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { port1, port2 } = new MessageChannel();
    let closed = 0;

    const link = new NodeLink(
      new LinkPort(port1, "local-node", createEpoch()),
      {
        epoch: createEpoch(),
        registry: new Registry(createEpoch()),
        provider: new LocalProvider(local),
        inbound: false,
        managed: true,
        cluster: "default",
        passive: false,
        startup: 1,
        secret: "",
        heartbeatInterval: 15000,
        heartbeatTimeout: 45000,
        handshakeTimeout: 15000,
      },
    );

    link.events.on("close", () => {
      closed += 1;
    });

    t.after(() => {
      local.close();
      port2.close();
    });

    link.hello();
    link.close();
    link.close();

    assert.equal(closed, 1);
  });

  test("rejects a call after the link closes", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { port1, port2 } = new MessageChannel();
    const link = new NodeLink(
      new LinkPort(port1, "local-node", createEpoch()),
      {
        epoch: createEpoch(),
        registry: new Registry(createEpoch()),
        provider: new LocalProvider(local),
        inbound: false,
        managed: true,
        cluster: "default",
        passive: false,
        startup: 1,
        secret: "",
        heartbeatInterval: 15000,
        heartbeatTimeout: 45000,
        handshakeTimeout: 15000,
      },
    );

    t.after(() => {
      local.close();
      port2.close();
    });

    link.close();

    await assert.rejects(
      link.call("peer", "math", "add", [], 50),
      (err: SwarmError) =>
        err.kind === "failed" &&
        err.code === "CLOSED" &&
        err.retriable === true &&
        err.message === "link is closed",
    );

    assert.equal(
      link.publish(
        pubsFrame([
          {
            t: "pub",
            seq: 1,
            ttl: 1,
            from: "local-node",
            origin: "local-node",
            topic: "news",
            data: 1,
          },
        ]),
      ),
      false,
    );
    assert.doesNotThrow(() => link.hello());
    assert.doesNotThrow(() =>
      link.forget({ service: "math", nodeId: "peer", meta: instanceMeta }),
    );
  });

  test("ignores frames and calls once an ancestor epoch ends", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const root = createEpoch();
    const link = new StubLink();
    const nodeLink = new NodeLink(link, {
      epoch: root.child(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 15000,
    });

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    root.abort();

    link.events.emit("envelope", { t: "ping", from: "peer-node" });
    nodeLink.hello();
    nodeLink.notify(
      pubsFrame([
        {
          t: "pub",
          seq: 1,
          ttl: 1,
          from: "stub-node",
          origin: "peer-node",
          topic: "news",
          data: 1,
        },
      ]),
    );
    nodeLink.forget({ service: "math", nodeId: "peer-node", meta: instanceMeta });

    assert.deepEqual(link.sent, []);
    assert.equal(link.closed, false);
    assert.equal(
      nodeLink.publish(
        pubsFrame([
          {
            t: "pub",
            seq: 2,
            ttl: 1,
            from: "stub-node",
            origin: "peer-node",
            topic: "news",
            data: 2,
          },
        ]),
      ),
      false,
    );
    assert.deepEqual(link.sent, []);
  });

  test("propagates the handler error kind, code and retriable over a link", async (t) => {
    const a = new Node({ secret: "test", cluster: "kind-a" });
    const b = new Node({ secret: "test", cluster: "kind-a" });
    const { port1, port2 } = new MessageChannel();

    t.after(() => {
      a.close();
      b.close();
      port1.close();
      port2.close();
    });

    serve(a, "boom", {
      byKind: () => {
        throw new SwarmError("rejected", "REJECTED", "denied");
      },
      byCode: () => {
        throw new SwarmError("failed", "CONGESTED", "peer is gone", true);
      },
    });

    const up = new Promise<WatchEvent>((resolve) => b.watch("boom", resolve));

    await Promise.all([b.attach(port2), a.attach(port1)]);

    await up;

    await assert.rejects(
      b.call("boom", "byKind"),
      (err: SwarmError) => err.kind === "rejected" && err.message === "denied",
    );
    await assert.rejects(
      b.call("boom", "byCode"),
      (err: SwarmError) =>
        err.kind === "failed" &&
        err.code === "CONGESTED" &&
        err.retriable === true &&
        err.message === "peer is gone",
    );
  });

  test("allows a watch while a link is closing", async (t) => {
    const a = new Node({ secret: "test", cluster: "closing-a" });
    const b = new Node({ secret: "test", cluster: "closing-a" });
    const { port1, port2 } = new MessageChannel();
    let error: unknown;

    t.after(() => {
      a.close();
      b.close();
      port1.close();
      port2.close();
    });

    serve(a, "math", { add: () => 0 });

    const up = new Promise<WatchEvent>((resolve) => b.watch("math", resolve));
    const closing = new Promise<void>((resolve) => {
      b.watch("math", (event) => {
        if (event.type !== "down") {
          return;
        }

        try {
          b.watch("late", () => {});
        } catch (err) {
          error = err;
        }

        resolve();
      });
    });

    await Promise.all([b.attach(port2), a.attach(port1)]);

    await up;

    a.close();
    await closing;

    assert.equal(error, undefined);
  });

  test("routes calls, errors, topics and unregistrations over a port", async (t) => {
    const a = new Node({ cluster: "link-a", secret: "s3cret" });
    const b = new Node({ cluster: "link-a", secret: "s3cret" });
    const { port1, port2 } = new MessageChannel();

    t.after(() => {
      a.close();
      b.close();
      port1.close();
      port2.close();
    });

    serve(a, "math", { add: (_ctx, x: number, y: number) => x + y });
    serve(a, "boom", {
      fail: () => {
        throw new Error("boom");
      },
      crash: () => {
        throw "oops";
      },
    });

    const up = new Promise<WatchEvent>((resolve) => b.watch("math", resolve));
    const down = new Promise<WatchEvent>((resolve) =>
      b.watch("math", (event) => {
        if (event.type === "down") {
          resolve(event);
        }
      }),
    );

    const attached = await Promise.all([b.attach(port2), a.attach(port1)]);

    assert.equal(attached[0], b);
    assert.equal(attached[1], a);

    assert.equal((await up).instance.nodeId, a.nodeId);
    assert.equal(await b.call("math", "add", [2, 3]), 5);
    await assert.rejects(
      b.call("boom", "fail"),
      (err: SwarmError) => err.kind === "failed" && err.message === "boom",
    );
    await assert.rejects(
      b.call("boom", "crash"),
      (err: SwarmError) => err.kind === "failed" && err.message === "oops",
    );
    await assert.rejects(
      b.call("math", "nope"),
      (err: SwarmError) => err.kind === "not-found",
    );

    const news = new Promise((resolve) => b.subscribe("news", resolve));

    a.publish("news", { ok: true });

    assert.deepEqual(await news, { ok: true });

    unregister(a, "math");

    assert.equal((await down).instance.nodeId, a.nodeId);

    const late = new Promise<WatchEvent>((resolve) => b.watch("late", resolve));
    const lateDown = new Promise<WatchEvent>((resolve) =>
      b.watch("late", (event) => {
        if (event.type === "down") {
          resolve(event);
        }
      }),
    );

    serve(a, "late", { ping: () => "pong" });

    assert.equal((await late).instance.nodeId, a.nodeId);
    assert.equal(await b.call("late", "ping"), "pong");

    a.close();

    assert.equal((await lateDown).instance.nodeId, a.nodeId);
  });

  test("closes a link that presents a second nodeId", async (t) => {
    const node = new Node({ secret: "test", cluster: "two-ids" });
    const { port1, port2 } = new MessageChannel();

    t.after(() => {
      node.close();
      port1.close();
      port2.close();
    });

    const up = (service: string) =>
      new Promise<WatchEvent>((resolve) => node.watch(service, resolve));

    const attaching = node.attach(port1);
    port2.start();

    port2.postMessage({
      t: "hello",
      cluster: "two-ids",
      from: "first",
      version: protocolVersion,
      startup: 1,
      token: signToken("test", "first"),
    });
    port2.postMessage({
      t: "changes",
      items: [{ t: "up", from: "first", service: "math", meta: instanceMeta }],
    });

    await attaching;
    await up("math");

    const closed = new Promise<boolean>((resolve) =>
      port2.addEventListener("close", () => resolve(true)),
    );

    port2.postMessage({
      t: "hello",
      cluster: "two-ids",
      from: "second",
      version: protocolVersion,
      startup: 1,
      token: signToken("test", "second"),
    });

    assert.equal(await within(closed, 5000), true);

    await assert.rejects(
      node.call("math", "add"),
      (err: SwarmError) => err.kind === "not-found",
    );
    await assert.rejects(
      node.call("echo", "ping"),
      (err: SwarmError) => err.kind === "not-found",
    );
  });

  test("reports a reply that cannot be cloned", async (t) => {
    const a = new Node({ secret: "test", cluster: "reply-a" });
    const b = new Node({ secret: "test", cluster: "reply-a" });
    const { port1, port2 } = new MessageChannel();

    t.after(() => {
      a.close();
      b.close();
      port1.close();
      port2.close();
    });

    serve(a, "ret", { bad: () => () => {} });

    const up = new Promise<WatchEvent>((resolve) => b.watch("ret", resolve));

    await Promise.all([a.attach(port1), b.attach(port2)]);

    await up;

    await assert.rejects(
      b.call("ret", "bad"),
      (err: SwarmError) =>
        err.kind === "failed" && err.message === "reply is not cloneable",
    );
  });

  test("closes a link whose hello token is invalid", async (t) => {
    const a = new Node({ cluster: "secret-a", secret: "s3cret" });
    const { port1, port2 } = new MessageChannel();

    t.after(() => {
      a.close();
      port1.close();
      port2.close();
    });

    const closed = new Promise<boolean>((resolve) =>
      port2.addEventListener("close", () => resolve(true)),
    );

    const attaching = a.attach(port1);
    attaching.catch(() => {});
    port2.start();
    port2.postMessage({
      t: "hello",
      cluster: "secret-a",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: await signToken("wrong-secret", "peer-node"),
    });

    assert.equal(await within(closed, 5000), true);

    await assert.rejects(attaching);

    await assert.rejects(
      a.call("math", "add"),
      (err: SwarmError) => err.kind === "not-found",
    );
  });

  test("uses the node secret for every link", async (t) => {
    const a = new Node({ cluster: "link-secret-a", secret: "node-secret" });
    const b = new Node({ cluster: "link-secret-a", secret: "wrong-secret" });
    const { port1, port2 } = new MessageChannel();

    t.after(() => {
      a.close();
      b.close();
      port1.close();
      port2.close();
    });

    serve(a, "math", { add: () => 1 });

    const attached = Promise.all([a.attach(port1), b.attach(port2)]);

    await assert.rejects(attached);

    assert.equal(b.info().links[0]?.peerId, undefined);
  });

  test("accepts registrations relayed for another origin", async (t) => {
    const node = new Node({ secret: "test", cluster: "relayed-sender" });
    const { port1, port2 } = new MessageChannel();
    const up = new Promise<WatchEvent>((resolve) =>
      node.watch("fake", resolve),
    );

    t.after(() => {
      node.close();
      port1.close();
      port2.close();
    });

    const attaching = node.attach(port1);
    port2.start();
    port2.postMessage({
      t: "hello",
      cluster: "relayed-sender",
      from: "peer",
      version: protocolVersion,
      startup: 1,
      token: signToken("test", "peer"),
    });
    port2.postMessage({
      t: "changes",
      items: [{ t: "up", from: "origin", service: "fake", meta: instanceMeta }],
    });

    await attaching;

    const event = await up;

    assert.equal(event.instance.nodeId, "origin");

    const down = new Promise<WatchEvent>((resolve) =>
      node.watch("fake", (message) => {
        if (message.type === "down") {
          resolve(message);
        }
      }),
    );

    port2.postMessage({
      t: "changes",
      items: [
        { t: "down", from: "origin", service: "fake", meta: instanceMeta },
      ],
    });

    assert.equal((await down).instance.nodeId, "origin");
  });

  test("applies every item of a changes frame", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { link, nodeLink } = attachStub(local);
    const downs: string[] = [];

    t.after(() => nodeLink.close());

    nodeLink.events.on("down", (instance) => downs.push(instance.nodeId));

    link.events.emit("envelope", {
      t: "changes",
      items: [
        { t: "up", from: "peer-node", service: "math", meta: instanceMeta },
        { t: "up", from: "origin", service: "math", meta: instanceMeta },
        { t: "down", from: "origin", service: "math", meta: instanceMeta },
      ],
    });

    assert.deepEqual(
      nodeLink.instances().map((instance) => instance.nodeId),
      ["peer-node"],
    );
    assert.deepEqual(downs, ["origin"]);
  });

  test("a passive node keeps no registry of the peer's changes", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { link, nodeLink } = attachStub(local, { passive: "leaf" });

    t.after(() => nodeLink.close());

    link.events.emit("envelope", {
      t: "changes",
      items: [
        { t: "up", from: "origin", service: "math", meta: instanceMeta },
        { t: "up", from: "peer-node", service: "math", meta: instanceMeta },
      ],
    });

    assert.deepEqual(nodeLink.instances(), []);

    const stub = new StubLink();
    const leaf = new NodeLink(stub, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 15000,
    });

    t.after(() => leaf.close());
    leaf.stage({
      t: "up",
      from: "other-node",
      service: "math",
      meta: instanceMeta,
    });

    assert.equal(leaf.outboxSize, 1);

    stub.events.emit("envelope", {
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
      passive: "leaf",
    });
    leaf.flushChanges();

    assert.equal(leaf.outboxSize, 0);
    assert.equal(stub.sent.some((message) => message.t === "changes"), false);
  });

  test("ignores a changes frame from an unauthenticated link", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const link = new StubLink();
    const nodeLink = new NodeLink(link, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 15000,
    });
    const dropped: SwarmError[] = [];

    t.after(() => nodeLink.close());
    nodeLink.events.on("drop", (error) => dropped.push(error));

    link.events.emit("envelope", {
      t: "changes",
      items: [{ t: "up", from: "origin", service: "math", meta: instanceMeta }],
    });

    assert.deepEqual(nodeLink.instances(), []);
    assert.equal(
      nodeLink.publish(
        pubsFrame([
          {
            t: "pub",
            seq: 1,
            ttl: 1,
            from: "stub-node",
            origin: "peer-node",
            topic: "news",
            data: 1,
          },
        ]),
      ),
      false,
    );
    assert.equal(dropped.length, 1);
    assert.equal(dropped[0].code, "PUB_DROPPED");
  });

  test("drops a publish that returns to its origin or spoofs the sender", async (t) => {
    const node = new Node({ secret: "test", cluster: "pub-origin" });
    const { port1, port2 } = new MessageChannel();
    const received: unknown[] = [];
    const done = new Promise<void>((resolve) =>
      node.subscribe("news", (data, origin) => {
        received.push({ data, origin });

        if (data === 2) {
          resolve();
        }
      }),
    );

    t.after(() => {
      node.close();
      port1.close();
      port2.close();
    });

    const attaching = node.attach(port1);
    port2.start();
    port2.postMessage({
      t: "hello",
      cluster: "pub-origin",
      from: "peer",
      version: protocolVersion,
      startup: 1,
      token: signToken("test", "peer"),
    });
    port2.postMessage({
      t: "pubs",
      items: [
        {
          t: "pub",
          seq: 1,
          ttl: 8,
          from: "peer",
          origin: node.nodeId,
          topic: "news",
          data: 1,
        },
      ],
    });
    port2.postMessage({
      t: "pubs",
      items: [
        {
          t: "pub",
          seq: 1,
          ttl: 8,
          from: "spoof",
          origin: "peer",
          topic: "news",
          data: 3,
        },
      ],
    });
    port2.postMessage({
      t: "pubs",
      items: [
        {
          t: "pub",
          seq: 1,
          ttl: 8,
          from: "peer",
          origin: "peer",
          topic: "news",
          data: 2,
        },
      ],
    });

    await attaching;
    await done;

    assert.deepEqual(received, [{ data: 2, origin: "peer" }]);
  });

  test("ignores a call addressed to another node", async (t) => {
    const node = new Node({ secret: "test", cluster: "call-target" });
    const { port1, port2 } = new MessageChannel();
    let calls = 0;

    serve(node, "math", {
      add: () => {
        calls += 1;
        return 7;
      },
    });

    const up = new Promise<WatchEvent>((resolve) =>
      node.watch("remote", resolve),
    );

    t.after(() => {
      node.close();
      port1.close();
      port2.close();
    });

    const attaching = node.attach(port1);
    port2.start();
    port2.postMessage({
      t: "hello",
      cluster: "call-target",
      from: "peer",
      version: protocolVersion,
      startup: 1,
      token: signToken("test", "peer"),
    });
    port2.postMessage({
      t: "changes",
      items: [{ t: "up", from: "peer", service: "remote", meta: instanceMeta }],
    });

    await attaching;
    await up;

    const reply = new Promise<{ id: string; value: unknown }>((resolve) =>
      port2.addEventListener("message", (event) => {
        if (event.data !== null && event.data.t === "reply") {
          resolve(event.data);
        }
      }),
    );

    port2.postMessage({
      t: "call",
      id: "wrong",
      from: "peer",
      to: "other",
      service: "math",
      method: "add",
      args: [1, 2],
    });
    port2.postMessage({
      t: "call",
      id: "right",
      from: "peer",
      to: node.nodeId,
      service: "math",
      method: "add",
      args: [1, 2],
    });

    const message = await reply;

    assert.equal(message.id, "right");
    assert.equal(message.value, 7);
    assert.equal(calls, 1);
  });
  test("exposes the peer id and follows service changes", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { port1, port2 } = new MessageChannel();
    const link = new NodeLink(
      new LinkPort(port1, "local-node", createEpoch()),
      {
        epoch: createEpoch(),
        registry: new Registry(createEpoch()),
        provider: new LocalProvider(local),
        inbound: false,
        managed: true,
        cluster: "default",
        passive: false,
        startup: 1,
        secret: "",
        heartbeatInterval: 15000,
        heartbeatTimeout: 45000,
        handshakeTimeout: 15000,
      },
    );

    t.after(() => {
      link.close();
      local.close();
      port2.close();
    });

    assert.equal(link.peerId, undefined);

    port2.start();
    port2.postMessage({
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
    });
    port2.postMessage({
      t: "changes",
      items: [
        { t: "up", from: "peer-node", service: "math", meta: instanceMeta },
      ],
    });

    await waitFor(() => link.instances().length === 1);

    assert.deepEqual(link.instances(), [
      { service: "math", nodeId: "peer-node", meta: instanceMeta },
    ]);
    assert.equal(link.peerId, "peer-node");

    port2.postMessage({
      t: "changes",
      items: [
        { t: "down", from: "peer-node", service: "math", meta: instanceMeta },
      ],
    });

    await waitFor(() => link.instances().length === 0);

    assert.deepEqual(link.instances(), []);
  });

  test("rejects a call whose arguments cannot be cloned", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { port1, port2 } = new MessageChannel();
    const link = new NodeLink(
      new LinkPort(port1, "local-node", createEpoch()),
      {
        epoch: createEpoch(),
        registry: new Registry(createEpoch()),
        provider: new LocalProvider(local),
        inbound: false,
        managed: true,
        cluster: "default",
        passive: false,
        startup: 1,
        secret: "",
        heartbeatInterval: 15000,
        heartbeatTimeout: 45000,
        handshakeTimeout: 15000,
      },
    );

    t.after(() => {
      link.close();
      local.close();
      port2.close();
    });

    await assert.rejects(
      link.call("peer-node", "math", "add", [() => {}], 50),
      (err: SwarmError) =>
        err.kind === "failed" && err.message === "arguments are not cloneable",
    );
  });

  test("sends or stages a cancel frame when the caller aborts or the call times out", async (t) => {
    for (const mode of ["abort", "timeout", "congested", "throwing"] as const) {
      const local = new NodeLocal(
        "local-node",
        createEpoch(),
        new Registry(createEpoch()),
      );
      const { link, nodeLink } = attachStub(local);
      const controller = new AbortController();

      t.after(() => {
        nodeLink.close();
        local.close();
      });

      if (mode === "congested") {
        link.congested = true;
      }

      let done: Promise<unknown>;

      if (mode === "timeout") {
        done = nodeLink.call("peer-node", "math", "add", [], 20);
        await assert.rejects(done, (err: SwarmError) => err.code === "TIMEOUT");
      } else {
        done = nodeLink.call(
          "peer-node",
          "math",
          "add",
          [],
          5000,
          undefined,
          undefined,
          controller.signal,
        );

        if (mode === "throwing") {
          link.failSendType = "cancel";
          link.nextError = new Error("boom");
        }

        controller.abort();
        await assert.rejects(
          done,
          (err: SwarmError) => err.code === "CANCELLED",
        );
      }

      if (mode === "congested") {
        link.congested = false;
        link.events.emit("drain");
      }

      const sent = link.sent.find((message) => message.t === "call");
      const cancel = link.sent.find((message) => message.t === "cancel");

      assert.ok(sent !== undefined && sent.t === "call");

      if (mode === "throwing") {
        assert.equal(cancel, undefined);
      } else {
        assert.ok(cancel !== undefined && cancel.t === "cancel");
        assert.equal(cancel.id, sent.id);
        assert.equal(cancel.to, "peer-node");
        assert.equal(cancel.code, mode === "timeout" ? "TIMEOUT" : undefined);
      }
    }
  });

  test("passes the frame's arrival time so a relayed call keeps its budget", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const provider = new LocalProvider(local);

    register(local, "math", { add: () => 1 });

    const { link, nodeLink } = attachStub(local, {}, provider);

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    const before = Date.now();

    link.events.emit("envelope", {
      t: "call",
      id: "c1",
      from: "peer-node",
      to: "stub-node",
      service: "math",
      method: "add",
      args: [],
      timeout: 200,
    });

    await Promise.resolve();

    assert.ok(provider.startedAt !== undefined);
    assert.ok(provider.startedAt >= before);
  });

  test("rejects a second call that reuses an in-flight id", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    let calls = 0;
    let release: (() => void) | undefined;

    register(local, "slow", {
      wait: () =>
        new Promise((resolve) => {
          calls += 1;
          release = () => resolve("done");
        }),
    });

    const { link, nodeLink } = attachStub(local);
    const drops: string[] = [];

    nodeLink.events.on("drop", (error) => drops.push(error.code));

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    const call = {
      t: "call" as const,
      id: "c1",
      from: "peer-node",
      to: "stub-node",
      service: "slow",
      method: "wait",
      args: [],
    };

    link.events.emit("envelope", call);
    link.events.emit("envelope", call);

    await new Promise((resolve) => setTimeout(resolve, 10));

    assert.equal(calls, 1);
    assert.equal(nodeLink.inboundCalls, 1);
    assert.deepEqual(drops, ["DUPLICATE_CALL"]);

    release?.();

    await new Promise((resolve) => setTimeout(resolve, 10));

    assert.equal(
      link.sent.filter((message) => message.t === "reply").length,
      1,
    );
  });

  test("aborts the handler and skips the reply when the peer cancels", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    let seen: { from: string; signal: AbortSignal } | undefined;

    register(local, "slow", {
      wait: (ctx) =>
        new Promise((resolve) => {
          seen = { from: ctx.from, signal: ctx.signal };
          ctx.signal.addEventListener("abort", () => resolve("late"));
        }),
    });

    const { link, nodeLink } = attachStub(local);

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    link.events.emit("envelope", {
      t: "call",
      id: "c1",
      from: "peer-node",
      to: "stub-node",
      service: "slow",
      method: "wait",
      args: [],
    });

    await Promise.resolve();

    assert.equal(seen?.from, "peer-node");
    assert.equal(seen?.signal.aborted, false);

    link.events.emit("envelope", {
      t: "cancel",
      id: "c1",
      from: "peer-node",
      to: "stub-node",
    });

    assert.equal(seen?.signal.aborted, true);

    await new Promise((resolve) => setTimeout(resolve, 10));

    assert.equal(
      link.sent.some(
        (message) => message.t === "reply" || message.t === "error",
      ),
      false,
    );

    link.events.emit("envelope", {
      t: "call",
      id: "c2",
      from: "peer-node",
      to: "stub-node",
      service: "slow",
      method: "wait",
      args: [],
    });

    await Promise.resolve();

    link.events.emit("envelope", {
      t: "cancel",
      id: "c2",
      from: "peer-node",
      to: "stub-node",
      code: "TIMEOUT",
    });

    assert.equal((seen?.signal.reason as SwarmError).code, "TIMEOUT");
  });

  test("ignores a cancel that names another node", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    let signal: AbortSignal | undefined;

    register(local, "slow", {
      wait: (ctx) =>
        new Promise((resolve) => {
          signal = ctx.signal;
          ctx.signal.addEventListener("abort", () => resolve("late"));
        }),
    });

    const { link, nodeLink } = attachStub(local);

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    link.events.emit("envelope", {
      t: "call",
      id: "c1",
      from: "peer-node",
      to: "stub-node",
      service: "slow",
      method: "wait",
      args: [],
    });

    await Promise.resolve();

    for (const cancel of [
      { t: "cancel" as const, id: "c1", from: "other-node", to: "stub-node" },
      { t: "cancel" as const, id: "c1", from: "peer-node", to: "other-node" },
      { t: "cancel" as const, id: "nope", from: "peer-node", to: "stub-node" },
    ]) {
      link.events.emit("envelope", cancel);
    }

    assert.equal(signal?.aborted, false);

    link.events.emit("envelope", {
      t: "cancel",
      id: "c1",
      from: "peer-node",
      to: "stub-node",
    });

    assert.equal(signal?.aborted, true);
  });

  test("fails pending calls when the peer closes", async (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { port1, port2 } = new MessageChannel();
    const link = new NodeLink(
      new LinkPort(port1, "local-node", createEpoch()),
      {
        epoch: createEpoch(),
        registry: new Registry(createEpoch()),
        provider: new LocalProvider(local),
        inbound: false,
        managed: true,
        cluster: "default",
        passive: false,
        startup: 1,
        secret: "",
        heartbeatInterval: 15000,
        heartbeatTimeout: 45000,
        handshakeTimeout: 15000,
      },
    );

    t.after(() => {
      link.close();
      local.close();
      port2.close();
    });

    const call = link.call("peer-node", "math", "add", [], 5000);

    port2.close();

    await assert.rejects(
      call,
      (err: SwarmError) =>
        err.kind === "failed" && err.message === "link is closed",
    );
  });

  test("closes a link that never completes the handshake", (t) => {
    mock.timers.enable({ apis: ["setInterval", "setTimeout", "Date"] });

    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const stub = new StubLink();
    const link = new NodeLink(stub, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 15000,
    });

    t.after(() => {
      link.close();
      local.close();
      mock.timers.reset();
    });

    mock.timers.tick(15000);

    assert.equal(link.peerId, undefined);
    assert.equal(stub.closed, true);
  });

  test("beat tolerates a failing ping send", (t) => {
    mock.timers.enable({ apis: ["setInterval", "Date"] });
    t.after(() => mock.timers.reset());

    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const stub = new StubLink();
    const link = new NodeLink(stub, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 15000,
    });

    t.after(() => {
      link.close();
      local.close();
    });

    stub.events.emit("envelope", {
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    stub.failNextSend = true;

    mock.timers.tick(15000);

    assert.equal(stub.closed, false);

    mock.timers.tick(15000);

    const pings = stub.sent.filter((message) => message.t === "ping");

    assert.equal(pings.length, 1);

    stub.congested = true;
    mock.timers.tick(15000);

    assert.equal(stub.sent.filter((message) => message.t === "ping").length, 1);

    stub.congested = false;
    stub.events.emit("drain");

    assert.equal(stub.sent.filter((message) => message.t === "ping").length, 2);
  });

  test("beat resends a ping when the previous pong is lost", (t) => {
    mock.timers.enable({ apis: ["setInterval", "Date"] });
    t.after(() => mock.timers.reset());

    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const stub = new StubLink();
    const link = new NodeLink(stub, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 15000,
    });

    t.after(() => {
      link.close();
      local.close();
    });

    stub.events.emit("envelope", {
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    mock.timers.tick(15000);

    (link as unknown as { beat(): void }).beat();

    assert.equal(stub.sent.filter((message) => message.t === "ping").length, 1);

    mock.timers.tick(15000);

    const pings = stub.sent.filter((message) => message.t === "ping");

    assert.equal(pings.length, 2);
  });

  test("honors a custom heartbeat timeout", (t) => {
    mock.timers.enable({ apis: ["setInterval", "setTimeout", "Date"] });
    t.after(() => mock.timers.reset());

    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const stub = new StubLink();
    const link = new NodeLink(stub, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 1000,
      heartbeatTimeout: 2000,
      handshakeTimeout: 15000,
    });

    t.after(() => {
      link.close();
      local.close();
    });

    stub.events.emit("envelope", {
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    mock.timers.tick(3000);

    assert.equal(stub.closed, true);
  });

  test("accepts a peer with the same major protocol version", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const stub = new StubLink();
    const link = new NodeLink(stub, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 15000,
    });

    t.after(() => {
      link.close();
      local.close();
    });

    stub.events.emit("envelope", {
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: Math.floor(protocolVersion / 100) * 100 + 99,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    assert.equal(link.peerId, "peer-node");
    assert.equal(stub.closed, false);
  });

  test("closes a link from another major protocol version", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const stub = new StubLink();
    const link = new NodeLink(stub, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider: new LocalProvider(local),
      inbound: false,
      managed: true,
      cluster: "default",
      passive: false,
      startup: 1,
      secret: "",
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 15000,
    });

    t.after(() => {
      link.close();
      local.close();
    });

    stub.events.emit("envelope", {
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: (Math.floor(protocolVersion / 100) + 1) * 100,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    assert.equal(link.peerId, undefined);
    assert.equal(stub.closed, true);
    assert.equal(link.closeCode, "VERSION_MISMATCH");
  });

  test("caps an inbound call timeout at 60 seconds", async (t) => {
    const stub = new StubLink();
    const timeouts: Array<number | undefined> = [];
    const provider = {
      registrations: () => [],
      invoke: (
        _service: string,
        _method: string,
        _args: unknown[],
        timeout?: number,
      ) => {
        timeouts.push(timeout);
      },
      publish: () => {},
    };
    const link = new NodeLink(stub, {
      epoch: createEpoch(),
      registry: new Registry(createEpoch()),
      provider,
      inbound: false,
      managed: true,
      startup: 1,
      secret: "",
      cluster: "default",
      passive: false,
      heartbeatInterval: 15000,
      heartbeatTimeout: 45000,
      handshakeTimeout: 15000,
    });

    t.after(() => link.close());

    stub.events.emit("envelope", {
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    stub.events.emit("envelope", {
      t: "call",
      id: "1",
      from: "peer-node",
      to: stub.nodeId,
      service: "math",
      method: "add",
      args: [],
      timeout: 120000,
    });
    stub.events.emit("envelope", {
      t: "call",
      id: "2",
      from: "peer-node",
      to: stub.nodeId,
      service: "math",
      method: "add",
      args: [],
      timeout: 5000,
    });
    stub.events.emit("envelope", {
      t: "call",
      id: "3",
      from: "peer-node",
      to: stub.nodeId,
      service: "math",
      method: "add",
      args: [],
    });

    await new Promise<void>((resolve) => setImmediate(resolve));

    assert.deepEqual(timeouts, [60000, 5000, 60000]);
  });

  test("flushes staged control frames ahead of staged pubs", async (t) => {
    const local = new NodeLocal("local-node", createEpoch(), new Registry(createEpoch()));
    const { link, nodeLink } = attachStub(local);
    link.sent.length = 0;
    const pubFrame = pubsFrame([
      {
        t: "pub",
        seq: 1,
        ttl: 8,
        from: "local-node",
        origin: "local-node",
        topic: "news",
        data: "hello",
      },
    ]);

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    link.congested = true;
    nodeLink.publish(pubFrame);
    const call = nodeLink.call(
      "peer-node",
      "math",
      "add",
      [],
      5000,
      8,
      "peer-node",
    );

    link.congested = false;
    link.events.emit("drain");
    await new Promise<void>((resolve) => setImmediate(resolve));

    const types = link.sent.map((message) => message.t);

    assert.equal(types.indexOf("call") < types.indexOf("pubs"), true);
    assert.equal(nodeLink.pendingSize, 0);

    const callMessage = link.sent.find((message) => message.t === "call");

    assert.ok(callMessage !== undefined && callMessage.t === "call");

    link.events.emit("envelope", {
      t: "reply",
      id: callMessage.id,
      from: "peer-node",
      to: "stub-node",
      value: 3,
    });

    assert.equal(await call, 3);

    register(local, "echo", { run: () => 7 });
    link.congested = true;
    link.events.emit("envelope", {
      t: "call",
      id: "call-reply",
      from: "peer-node",
      to: "stub-node",
      service: "echo",
      method: "run",
      args: [],
    });

    await new Promise<void>((resolve) => setImmediate(resolve));

    assert.equal(
      link.sent.some((message) => message.t === "reply"),
      false,
    );

    link.congested = false;
    link.events.emit("drain");

    const reply = link.sent.find((message) => message.t === "reply");

    assert.ok(reply !== undefined && reply.t === "reply");
    assert.equal(reply.id, "call-reply");
    assert.equal(reply.value, 7);
  });

  test("admits pubs past the queue budget and closes the gate for the next delivery", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const { link, nodeLink } = attachStub(local);
    link.sent.length = 0;
    const drops: SwarmError[] = [];

    t.after(() => {
      nodeLink.close();
      local.close();
    });

    nodeLink.events.on("drop", (error) => drops.push(error));
    link.congested = true;

    const pubFrame = pubsFrame([
      {
        t: "pub",
        seq: 1,
        ttl: 8,
        from: "local-node",
        origin: "local-node",
        topic: "news",
        data: "x".repeat(15 * 1024 * 1024),
      },
    ]);

    assert.equal(nodeLink.acceptsPub(), true);
    assert.equal(nodeLink.publish(pubFrame), true);
    assert.equal(nodeLink.publish(pubFrame), true);
    assert.equal(nodeLink.acceptsPub(), true);
    assert.equal(nodeLink.publish(pubFrame), true);
    assert.equal(nodeLink.acceptsPub(), false);
    assert.equal(nodeLink.pubQueueBytes > maxEnvelopeSize * 2, true);
    assert.equal(nodeLink.pendingSize, 3);
    assert.equal(drops.length, 0);
    assert.equal(link.sent.length, 0);

    link.congested = false;
    link.events.emit("drain");

    assert.equal(nodeLink.pendingSize, 0);
    assert.equal(nodeLink.acceptsPub(), true);
    assert.equal(drops.length, 0);
    assert.equal(link.sent.filter((message) => message.t === "pubs").length, 3);
  });
});

describe("shared Registry across links", () => {
  const changes = (
    items: Array<{
      t: "up" | "down";
      from: string;
      service: string;
      meta: typeof instanceMeta;
    }>,
  ) => ({
    t: "changes" as const,
    items,
  });

  test("a shared instance stays up until every link retracts or closes", (t) => {
    for (const release of ["down", "close"] as const) {
      const local = new NodeLocal(
        "local-node",
        createEpoch(),
        new Registry(createEpoch()),
      );
      const registry = new Registry(createEpoch());
      const { link: a, nodeLink: linkA } = attachStub(
        local,
        {},
        undefined,
        registry,
      );
      const { link: b, nodeLink: linkB } = attachStub(
        local,
        {},
        undefined,
        registry,
      );
      const events: WatchEvent[] = [];

      t.after(() => {
        linkA.close();
        linkB.close();
      });

      registry.watch((event) => events.push(event));

      const up = changes([
        { t: "up", from: "origin", service: "math", meta: instanceMeta },
      ]);
      a.events.emit("envelope", up);
      b.events.emit("envelope", up);

      assert.equal(registry.instances("math").length, 1);
      assert.equal(events.filter((event) => event.type === "up").length, 1);

      if (release === "down") {
        a.events.emit(
          "envelope",
          changes([
            { t: "down", from: "origin", service: "math", meta: instanceMeta },
          ]),
        );
      } else {
        linkA.close();
        assert.equal(linkA.instances().length, 0);
        assert.equal(linkB.instances().length, 1);
      }

      assert.equal(registry.instances("math").length, 1);
      assert.equal(events.filter((event) => event.type === "down").length, 0);

      if (release === "down") {
        b.events.emit(
          "envelope",
          changes([
            { t: "down", from: "origin", service: "math", meta: instanceMeta },
          ]),
        );
      } else {
        linkB.close();
      }

      assert.equal(registry.instances("math").length, 0);
      assert.equal(events.filter((event) => event.type === "down").length, 1);
    }
  });

  test("each link keeps its own meta while the global view follows the strongest", (t) => {
    const local = new NodeLocal(
      "local-node",
      createEpoch(),
      new Registry(createEpoch()),
    );
    const registry = new Registry(createEpoch());
    const { link: a, nodeLink: linkA } = attachStub(
      local,
      {},
      undefined,
      registry,
    );
    const { link: b, nodeLink: linkB } = attachStub(
      local,
      {},
      undefined,
      registry,
    );
    const candidate = { ...instanceMeta, phase: "candidate" as const };

    t.after(() => {
      linkA.close();
      linkB.close();
    });

    a.events.emit(
      "envelope",
      changes([{ t: "up", from: "origin", service: "math", meta: candidate }]),
    );
    b.events.emit(
      "envelope",
      changes([
        { t: "up", from: "origin", service: "math", meta: instanceMeta },
      ]),
    );

    assert.deepEqual(linkA.instances(), [
      { service: "math", nodeId: "origin", meta: candidate },
    ]);
    assert.deepEqual(linkB.instances(), [
      { service: "math", nodeId: "origin", meta: instanceMeta },
    ]);
    assert.deepEqual(registry.instances("math"), [
      { service: "math", nodeId: "origin", meta: instanceMeta },
    ]);
  });
});

describe("ready", () => {
  const makeLink = () => {
    const link = new StubLink();

    return {
      link,
      nodeLink: new NodeLink(link, {
        epoch: createEpoch(),
        registry: new Registry(createEpoch()),
        provider: new LocalProvider(
          new NodeLocal(
            "local-node",
            createEpoch(),
            new Registry(createEpoch()),
          ),
        ),
        inbound: false,
        managed: true,
        cluster: "default",
        passive: false,
        startup: 1,
        secret: "",
        heartbeatInterval: 15000,
        heartbeatTimeout: 45000,
        handshakeTimeout: 15000,
      }),
    };
  };

  test("resolves after the handshake completes", async () => {
    const { link, nodeLink } = makeLink();
    const ready = nodeLink.ready();

    link.events.emit("envelope", {
      t: "hello",
      cluster: "default",
      from: "peer-node",
      version: protocolVersion,
      startup: 1,
      token: signToken("", "peer-node"),
    });

    await ready;

    assert.equal(nodeLink.peerId, "peer-node");

    nodeLink.close();
  });

  test("rejects when the link closes before the peer answers", async () => {
    const { nodeLink } = makeLink();
    const ready = nodeLink.ready();

    nodeLink.close();

    await assert.rejects(
      ready,
      (err: SwarmError) => err.kind === "failed" && err.code === "CLOSED",
    );
  });

  test("rejects when it is called on a closed link", async () => {
    const { nodeLink } = makeLink();

    nodeLink.close();

    await assert.rejects(
      nodeLink.ready(),
      (err: SwarmError) => err.kind === "failed" && err.code === "CLOSED",
    );
  });
});
