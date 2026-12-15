/*
 * linkport.test.ts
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
import { LinkPort } from "./linkport.ts";
import { frame } from "./frame.ts";
import { SwarmError } from "./errors.ts";
import type { Envelope } from "./envelope.ts";

const pub = (data: unknown, topic = "news", from = "node-a") => ({
  t: "pubs" as const,
  items: [
    { t: "pub" as const, id: "pub-1", ttl: 8, from, origin: from, topic, data },
  ],
});

describe("LinkPort", () => {
  test("ignores data that is not an envelope", async (t) => {
    const { port1, port2 } = new MessageChannel();
    const link = new LinkPort(port1, "node-a", createEpoch());
    let count = 0;

    t.after(() => {
      link.close();
      port2.close();
    });

    const done = new Promise<void>((resolve) => {
      link.events.on("envelope", (message) => {
        count += 1;

        if (message.t === "pubs") {
          resolve();
        }
      });
    });

    port2.start();
    port2.postMessage(null);
    port2.postMessage("text");
    port2.postMessage(42);
    port2.postMessage(pub(null));

    await done;

    assert.equal(count, 1);
  });

  test("close closes the port and is idempotent", async (t) => {
    const { port1, port2 } = new MessageChannel();
    const link = new LinkPort(port1, "node-a", createEpoch());

    t.after(() => {
      port2.close();
    });

    const closed = new Promise<void>((resolve) =>
      port2.addEventListener("close", () => resolve()),
    );

    port2.start();
    link.close();

    await closed;

    assert.doesNotThrow(() => {
      link.close();
      link.send(frame(pub(1)));
    });
  });

  test("emits close once when the peer closes the port", async (t) => {
    const { port1, port2 } = new MessageChannel();
    const link = new LinkPort(port1, "node-a", createEpoch());
    let count = 0;

    t.after(() => {
      link.close();
      port2.close();
    });

    const closed = new Promise<void>((resolve) => {
      link.events.on("close", () => {
        count += 1;
        resolve();
      });
    });

    port2.start();
    port2.close();

    await closed;

    assert.equal(count, 1);
  });

  test("rejects a port that is already linked", async (t) => {
    const { port1, port2 } = new MessageChannel();
    const link = new LinkPort(port1, "node-a", createEpoch());

    t.after(() => {
      link.close();
      port2.close();
    });

    assert.throws(
      () => new LinkPort(port1, "node-a", createEpoch()),
      (err: SwarmError) =>
        err.kind === "rejected" && err.message === "port is already linked",
    );

    const received = new Promise<Envelope>((resolve) =>
      link.events.on("envelope", resolve),
    );

    port2.start();
    port2.postMessage(pub(1));

    assert.equal((await received).t, "pubs");
  });

  test("links different ports independently", async (t) => {
    const first = new MessageChannel();
    const second = new MessageChannel();
    const a = new LinkPort(first.port1, "node-a", createEpoch());
    const b = new LinkPort(second.port1, "node-b", createEpoch());
    const received: Envelope[] = [];

    t.after(() => {
      a.close();
      b.close();
      first.port2.close();
      second.port2.close();
    });

    const both = new Promise<void>((resolve) => {
      const collect = (message: Envelope) => {
        received.push(message);

        if (received.length === 2) {
          resolve();
        }
      };

      a.events.on("envelope", collect);
      b.events.on("envelope", collect);
    });

    first.port2.start();
    second.port2.start();
    first.port2.postMessage(pub(1, "a"));
    second.port2.postMessage(pub(2, "b", "node-b"));

    await both;

    assert.deepEqual(
      received
        .map((message) =>
          message.t === "pubs" ? message.items[0].topic : "",
        )
        .sort(),
      ["a", "b"],
    );
  });
  test("propagates data clone errors", (t) => {
    const { port1, port2 } = new MessageChannel();
    const link = new LinkPort(port1, "node-a", createEpoch());

    t.after(() => {
      link.close();
      port2.close();
    });

    assert.throws(
      () => link.send(frame(pub(() => {}))),
      (err: Error) => err.name === "DataCloneError",
    );
  });

  test("ignores a send once an ancestor epoch ends", () => {
    const posted: unknown[] = [];
    const port = {
      postMessage(message: unknown) {
        posted.push(message);
      },
      addEventListener() {},
      removeEventListener() {},
      start() {},
      close() {},
    };
    const root = createEpoch();
    const link = new LinkPort(port, "node-a", root.child());

    root.abort();
    link.send(frame(pub(1)));

    assert.equal(posted.length, 0);
  });

  test("ignores a send after the port is closed", (t) => {
    const { port1, port2 } = new MessageChannel();
    const link = new LinkPort(port1, "node-a", createEpoch());

    t.after(() => {
      link.close();
      port2.close();
    });

    port2.start();
    port1.close();

    assert.doesNotThrow(() => link.send(frame(pub(1))));
  });

  test(
    "closes when the peer sends a close message",
    { timeout: 3000 },
    async (t) => {
      const { port1, port2 } = new MessageChannel();
      const link = new LinkPort(port1, "node-a", createEpoch());
      let count = 0;

      t.after(() => {
        link.close();
        port2.close();
      });

      const closed = new Promise<void>((resolve) => {
        link.events.on("close", () => {
          count += 1;
          resolve();
        });
      });

      port2.start();
      port2.postMessage({ t: "close" });

      await closed;

      assert.equal(count, 1);
    },
  );

  test("a throwing drop listener reaches the configured onError", (t) => {
    const { port1, port2 } = new MessageChannel();
    const errors: unknown[] = [];
    const link = new LinkPort(port1, "node-a", createEpoch(), (error) => errors.push(error));

    t.after(() => {
      link.close();
      port2.close();
    });

    link.events.on("drop", () => {
      throw new Error("boom-drop");
    });
    link.events.emit(
      "drop",
      new SwarmError("failed", "FRAME_DROPPED", "bad frame", false),
    );

    assert.deepEqual(
      errors.map((error) => (error as Error).message),
      ["boom-drop"],
    );
  });
});
