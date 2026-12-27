/*
 * pubsub.test.ts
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
import { PubSub } from "./pubsub.ts";
import { createEpoch } from "./epoch.ts";
import { SwarmError } from "./errors.ts";
import { maxEnvelopeSize } from "./codec.ts";
import type { Frame } from "./frame.ts";
import type { NodeLink } from "./nodelink.ts";
import type { Epoch } from "./epoch.ts";

type Sent = {
  topic: string;
  data: unknown;
  origin: string;
  seq: number;
  ttl: number;
};

function makeLink(
  peerId: string,
  sent: Sent[],
  fail?: Error,
  transport: string = "tcp",
  acceptsPub: () => boolean = () => true,
) {
  return {
    peerId,
    transport,
    acceptsPub,
    publish(frame: Frame) {
      if (fail !== undefined) {
        throw fail;
      }

      if (frame.message.t !== "pubs") {
        return;
      }

      for (const item of frame.message.items) {
        const { topic, data, origin, seq, ttl } = item;

        sent.push({ topic, data, origin, seq, ttl });
      }
    },
  } as unknown as NodeLink;
}

function makePubSub(links: NodeLink[], maxHops = 3, epoch?: Epoch) {
  const local: Array<{ topic: string; data: unknown; origin: string }> = [];
  const dropped: SwarmError[] = [];

  const pubsub = new PubSub({
    epoch: epoch !== undefined ? epoch : createEpoch(),
    nodeId: "self",
    maxHops,
    links: () => links,
    local: (topic, data, origin) => local.push({ topic, data, origin }),
    drop: (error) => dropped.push(error),
  });

  return { pubsub, local, dropped };
}

function flush() {
  return new Promise<void>((resolve) => setImmediate(resolve));
}

describe("PubSub", () => {
  test("publish keeps fanning out when a link fails", async () => {
    const sent: Sent[] = [];
    const { pubsub, local, dropped } = makePubSub([
      makeLink("a", [], new Error("congested")),
      makeLink("b", sent),
    ]);

    pubsub.publish("topic", "data", undefined, undefined, 1);

    await flush();

    assert.equal(sent.length, 1);
    assert.deepEqual(local, [{ topic: "topic", data: "data", origin: "self" }]);
    assert.equal(dropped.length, 1);
    assert.equal(dropped[0].code, "PUB_DROPPED");
    assert.equal(dropped[0].message, "congested");
  });

  test("reports a frame that a link rejects", async () => {
    const sent: Sent[] = [];
    const invalid = new SwarmError("failed", "ENVELOPE_INVALID", "bad payload");
    const { pubsub, local, dropped } = makePubSub([
      makeLink("a", [], invalid),
      makeLink("b", sent),
    ]);

    pubsub.publish("topic", "data", undefined, undefined, 1);

    await flush();

    assert.equal(sent.length, 1);
    assert.equal(local.length, 1);
    assert.equal(dropped.length, 1);
    assert.equal(dropped[0].code, "PUB_DROPPED");
    assert.equal(dropped[0].message, "bad payload");
  });

  test("forwards a received ttl without clamping to the local hop limit", async () => {
    const sent: Sent[] = [];
    const { pubsub } = makePubSub(
      [makeLink("a", sent), makeLink("b", sent)],
      1,
    );

    pubsub.publish("topic", "data", "origin", "a", 1, 5);

    await flush();

    assert.equal(sent.length, 1);
    assert.equal(sent[0].ttl, 4);
  });

  test("publish forwards coalesced bursts to every link and publishes locally", async () => {
    const first: Sent[] = [];
    const second: Sent[] = [];
    const { pubsub, local } = makePubSub([
      makeLink("a", first),
      makeLink("b", second),
    ]);

    for (let i = 1; i <= 3; i += 1) {
      assert.equal(
        pubsub.publish("topic", { value: i }, undefined, undefined, i),
        true,
      );
    }

    assert.equal(first.length, 0);
    assert.equal(second.length, 0);

    await flush();

    const expected = [1, 2, 3].map((value) => ({
      topic: "topic",
      data: { value },
      origin: "self",
      seq: value,
      ttl: 2,
    }));

    assert.deepEqual(first, expected);
    assert.deepEqual(second, expected);
    assert.deepEqual(
      local,
      [1, 2, 3].map((value) => ({
        topic: "topic",
        data: { value },
        origin: "self",
      })),
    );
  });

  test("publish skips the link the message came from", async () => {
    const first: Sent[] = [];
    const second: Sent[] = [];
    const { pubsub } = makePubSub([
      makeLink("a", first),
      makeLink("b", second),
    ]);

    pubsub.publish("topic", "data", "origin", "a", 1);

    await flush();

    assert.equal(first.length, 0);
    assert.equal(second.length, 1);
    assert.equal(second[0].origin, "origin");
  });

  test("publish tracks seq per source and accepts only newer ones", async () => {
    const sent: Sent[] = [];
    const { pubsub, local } = makePubSub([makeLink("a", sent)]);

    assert.equal(pubsub.publish("topic", "first", undefined, undefined, 6), true);
    assert.equal(pubsub.publish("topic", "older", undefined, undefined, 5), false);
    assert.equal(pubsub.publish("topic", "same", undefined, undefined, 6), false);
    assert.equal(pubsub.publish("topic", "newer", undefined, undefined, 7), true);
    assert.equal(pubsub.publish("topic", "a", "origin-a", undefined, 5), true);
    assert.equal(pubsub.publish("topic", "b", "origin-b", undefined, 5), true);

    await flush();

    assert.deepEqual(
      sent.map((item) => [item.origin, item.seq]),
      [
        ["self", 6],
        ["self", 7],
        ["origin-a", 5],
        ["origin-b", 5],
      ],
    );
    assert.equal(local.length, 4);
  });

  test("refreshes the position of an active origin before eviction", () => {
    const { pubsub } = makePubSub([makeLink("a", [])], 0);
    const seen = (pubsub as unknown as { seen: Map<string, number> }).seen;

    pubsub.publish("topic", "keep", "keep", undefined, 1);

    for (let i = 0; i < 1023; i += 1) {
      pubsub.publish("topic", i, `fill-${i}`, undefined, 1);
    }

    assert.equal(seen.size, 1024);

    pubsub.publish("topic", "keep", "keep", undefined, 2);
    assert.equal(seen.keys().next().value, "fill-0");

    for (let i = 0; i < 1023; i += 1) {
      pubsub.publish("topic", i, `more-${i}`, undefined, 1);
    }

    assert.equal(seen.size, 1024);
    assert.equal(seen.has("keep"), true);
  });

  test("publish does not forward when the ttl is exhausted", async () => {
    const sent: Sent[] = [];
    const { pubsub, local } = makePubSub([makeLink("a", sent)]);

    pubsub.publish("topic", "data", undefined, undefined, 1, 0);

    await flush();

    assert.equal(sent.length, 0);
    assert.equal(local.length, 1);
  });

  test("publish reports a clone failure from a port link", async () => {
    const error = Object.assign(new Error("clone"), { name: "DataCloneError" });
    const { pubsub, local, dropped } = makePubSub([makeLink("a", [], error)]);

    pubsub.publish("topic", "data", undefined, undefined, 1);

    await flush();

    assert.equal(local.length, 1);
    assert.equal(dropped.length, 1);
    assert.equal(dropped[0].code, "PUB_DROPPED");
    assert.equal(dropped[0].message, "data is not cloneable");
  });

  test("publish delivers locally when the payload cannot be encoded", async () => {
    const sent: Sent[] = [];
    const { pubsub, local, dropped } = makePubSub([makeLink("a", sent)]);

    pubsub.publish("topic", () => {}, undefined, undefined, 1);

    await flush();

    assert.equal(sent.length, 0);
    assert.equal(local.length, 1);
    assert.equal(dropped.length, 1);
    assert.equal(dropped[0].code, "PUB_DROPPED");
    assert.equal(dropped[0].message, "envelope is not encodable");
  });

  test("a parent abort stops the publishes", async () => {
    const sent: Sent[] = [];
    const root = createEpoch();
    const { pubsub } = makePubSub([makeLink("a", sent)], 3, root.child());

    root.abort();
    pubsub.publish("topic", "data", undefined, undefined, 1);
    await flush();

    assert.equal(sent.length, 0);
  });

  test("a closed pubsub publishes nothing", async () => {
    const sent: Sent[] = [];
    const { pubsub } = makePubSub([makeLink("a", sent)]);

    pubsub.publish("topic", "data", undefined, undefined, 1);
    await flush();
    pubsub.close();

    pubsub.publish("topic", "data", undefined, undefined, 2);
    await flush();

    assert.equal(sent.length, 1);
  });

  test("close drops the queued publishes", async () => {
    const sent: Sent[] = [];
    const { pubsub } = makePubSub([makeLink("a", sent)]);

    pubsub.publish("topic", "data", undefined, undefined, 1);
    pubsub.close();

    await flush();

    assert.equal(sent.length, 0);
  });

  test("port links deliver payloads that cannot be encoded", async () => {
    const sent: Sent[] = [];
    const map = new Map([["a", 1]]);
    const { pubsub, dropped } = makePubSub([
      makeLink("a", sent, undefined, "port"),
    ]);

    pubsub.publish("topic", map, undefined, undefined, 1);
    pubsub.publish(
      "topic",
      "x".repeat(maxEnvelopeSize + 1),
      undefined,
      undefined,
      2,
    );

    await flush();

    assert.equal(sent.length, 2);
    assert.equal(sent[0].data, map);
    assert.equal((sent[1].data as string).length, maxEnvelopeSize + 1);
    assert.equal(dropped.length, 0);
  });

  test("no links does not report an undeliverable payload", async () => {
    const { pubsub, dropped } = makePubSub([]);

    pubsub.publish("topic", new Map(), undefined, undefined, 1);

    await flush();

    assert.equal(dropped.length, 0);
  });

  test("keeps publishes queued during a flush", async () => {
    const sent: Sent[] = [];
    const local: unknown[] = [];
    const dropped: SwarmError[] = [];
    let fail: Error | undefined = new Error("congested");
    const link = {
      peerId: "a",
      transport: "tcp",
      acceptsPub: () => true,
      publish(frame: Frame) {
        if (fail !== undefined) {
          const error = fail;
          fail = undefined;
          throw error;
        }

        if (frame.message.t !== "pubs") {
          return;
        }

        for (const item of frame.message.items) {
          sent.push({
            topic: item.topic,
            data: item.data,
            origin: item.origin,
            seq: item.seq,
            ttl: item.ttl,
          });
        }
      },
    } as unknown as NodeLink;
    const pubsub = new PubSub({
      epoch: createEpoch(),
      nodeId: "self",
      maxHops: 3,
      links: () => [link],
      local: (topic, data, origin) => local.push({ topic, data, origin }),
      drop: (error) => {
        dropped.push(error);
        pubsub.publish("retry", "data", undefined, undefined, 2);
      },
    });

    pubsub.publish("topic", "data", undefined, undefined, 1);

    await flush();
    await flush();

    assert.equal(sent.length, 1);
    assert.equal(sent[0].topic, "retry");
    assert.equal(dropped.length, 1);
  });

  test("rejects an invalid seq or ttl without poisoning the frame", async () => {
    const sent: Sent[] = [];
    const { pubsub, local, dropped } = makePubSub([makeLink("a", sent)]);

    assert.equal(pubsub.publish("topic", "bad-seq", undefined, undefined, -1), false);
    assert.equal(pubsub.publish("topic", "bad-ttl", undefined, undefined, 2, 1.5), false);
    assert.equal(pubsub.publish("topic", "good", undefined, undefined, 3), true);

    await flush();

    assert.equal(sent.length, 1);
    assert.equal(sent[0].seq, 3);
    assert.equal(local.length, 1);
    assert.equal(dropped.length, 2);
    assert.deepEqual(
      dropped.map((item) => item.message),
      ["invalid seq", "invalid ttl"],
    );
  });

  test("returns false without local delivery when a link gate is closed and keeps the seq retryable", async () => {
    const sent: Sent[] = [];
    let accepts = false;
    const { pubsub, local, dropped } = makePubSub([
      makeLink("a", sent, undefined, "tcp", () => accepts),
    ]);

    assert.equal(
      pubsub.publish("topic", "first", undefined, undefined, 1),
      false,
    );
    await flush();

    assert.equal(sent.length, 0);
    assert.deepEqual(local, []);
    assert.equal(dropped.length, 1);
    assert.equal(dropped[0].message, "link is congested");

    assert.equal(
      pubsub.publish("topic", "relayed", "origin-a", "other", 1),
      true,
    );
    await flush();

    assert.deepEqual(
      sent.map((item) => item.data),
      ["relayed"],
    );
    assert.deepEqual(local, [
      { topic: "topic", data: "relayed", origin: "origin-a" },
    ]);
    assert.equal(dropped.length, 1);

    sent.length = 0;
    local.length = 0;
    accepts = true;

    assert.equal(
      pubsub.publish("topic", "retry", undefined, undefined, 1),
      true,
    );
    await flush();

    assert.deepEqual(
      sent.map((item) => item.data),
      ["retry"],
    );
    assert.deepEqual(local, [
      { topic: "topic", data: "retry", origin: "self" },
    ]);
    assert.equal(dropped.length, 1);
  });
});
