/*
 * balancer.test.ts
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
import { Balancer } from "./balancer.ts";
import { SwarmError } from "./errors.ts";
import type { LinkTransport } from "./link.ts";
import type { NodeLink } from "./nodelink.ts";

function stub(transport: LinkTransport, ...services: string[]) {
  return {
    transport,
    latency: undefined as number | undefined,
    has: (service: string) => services.includes(service),
    owned: (service: string) => services.includes(service),
  };
}

function link(peerId: string, call: () => Promise<unknown>) {
  return {
    transport: "port" as LinkTransport,
    latency: undefined as number | undefined,
    peerId,
    has: (service: string) => service === "math",
    owned: (service: string) => service === "math",
    call,
  } as unknown as NodeLink;
}

describe("Balancer", () => {
  test("orders candidates by transport, latency and service", () => {
    const balancer = new Balancer();
    const socket = stub("socket", "math");
    const port = stub("port", "math");

    assert.deepEqual(balancer.order("math", [socket, port]), [port, socket]);

    const measured = stub("socket", "math");
    const unknown = stub("socket", "math");

    measured.latency = 30;

    assert.deepEqual(balancer.order("math", [unknown, measured]), [
      measured,
      unknown,
    ]);

    const p1 = stub("port", "math");
    const p2 = stub("port", "math");
    const s1 = stub("socket", "math");
    const s2 = stub("socket", "math");

    s1.latency = 10;
    s2.latency = 2;

    assert.deepEqual(balancer.order("math", [p1, p2], [s1, s2]), [
      p1,
      p2,
      s2,
      s1,
    ]);

    const math = stub("port", "math");
    const echo = stub("port", "echo");

    assert.deepEqual(balancer.order("math", [math, echo]), [math]);
    assert.deepEqual(balancer.order("echo", [math, echo]), [echo]);
    assert.deepEqual(balancer.order("nope", [math]), []);
    assert.deepEqual(balancer.order("nope"), []);
  });

  test("rotates the candidates it serves", () => {
    const balancer = new Balancer();
    const a = stub("port", "rot-a");
    const b = stub("port", "rot-a");

    assert.deepEqual(balancer.order("rot-a", [a, b]), [a, b]);
    assert.deepEqual(balancer.order("rot-a", [a, b]), [b, a]);
    assert.deepEqual(balancer.order("rot-a", [a, b]), [a, b]);

    const s1 = stub("socket", "rot-b");
    const s2 = stub("socket", "rot-b");

    s1.latency = 12;
    s2.latency = 14;

    assert.deepEqual(balancer.order("rot-b", [s1, s2]), [s1, s2]);
    assert.deepEqual(balancer.order("rot-b", [s1, s2]), [s2, s1]);

    const x = stub("port", "rot-c");
    const y = stub("port", "rot-c");

    assert.deepEqual(balancer.order("rot-c", [x], [y]), [x, y]);
    assert.deepEqual(balancer.order("rot-c", [x], [y]), [y, x]);

    const m1 = stub("port", "rot-d", "rot-e");
    const m2 = stub("port", "rot-d", "rot-e");

    assert.deepEqual(balancer.order("rot-d", [m1, m2]), [m1, m2]);
    assert.deepEqual(balancer.order("rot-e", [m1, m2]), [m1, m2]);
    assert.deepEqual(balancer.order("rot-d", [m1, m2]), [m2, m1]);
    assert.deepEqual(balancer.order("rot-e", [m1, m2]), [m2, m1]);

    const p1 = stub("port", "rot-f");
    const p2 = stub("port", "rot-f");
    const q1 = stub("socket", "rot-f");
    const q2 = stub("socket", "rot-f");

    q1.latency = 10;
    q2.latency = 2;

    assert.deepEqual(balancer.order("rot-f", [p1, p2], [q1, q2]), [
      p1,
      p2,
      q2,
      q1,
    ]);
    assert.deepEqual(balancer.order("rot-f", [p1, p2], [q1, q2]), [
      p2,
      p1,
      q2,
      q1,
    ]);
  });

  test("caps the cursor table when service names are dynamic", () => {
    const balancer = new Balancer();
    const any = {
      transport: "port" as LinkTransport,
      latency: undefined as number | undefined,
      has: () => true,
      owned: () => true,
    };

    for (let i = 0; i < 5000; i++) {
      balancer.order(`svc-${i}`, [any]);
    }

    const cursors = (
      balancer as unknown as { cursors: Map<string, number> }
    ).cursors;

    assert.equal(cursors.size, 1024);
    assert.equal(cursors.has("svc-0"), false);
    assert.equal(cursors.has("svc-4999"), true);
  });

  test("invoke rejects a service no link serves", () => {
    const balancer = new Balancer();

    assert.throws(
      () => balancer.invoke("nope", "add", [], 10, 8, undefined, undefined),
      (err: SwarmError) => err.kind === "not-found",
    );
  });

  test("invoke retries the next link when a peer misses the service", async () => {
    const balancer = new Balancer();
    const stale = link("stale", async () => {
      throw new SwarmError(
        "not-found",
        "NOT_FOUND",
        "service not found: math",
        true,
      );
    });
    const healthy = link("healthy", async () => 7);

    assert.equal(
      await balancer.invoke(
        "math",
        "add",
        [1, 2],
        10,
        8,
        undefined,
        undefined,
        [stale, healthy],
      ),
      7,
    );
  });

  test("invoke does not retry the next link when a call is rejected", async () => {
    const balancer = new Balancer();
    let calls = 0;
    const rejecting = link("rejecting", async () => {
      calls += 1;
      throw new SwarmError("rejected", "REJECTED", "bad arguments");
    });
    const healthy = link("healthy", async () => 7);

    await assert.rejects(
      balancer.invoke("math", "add", [], 10, 8, undefined, undefined, [
        rejecting,
        healthy,
      ]),
      (err: SwarmError) => err.kind === "rejected",
    );
    assert.equal(calls, 1);
  });

  test("invoke does not retry the next link when a call times out", async () => {
    const balancer = new Balancer();
    let calls = 0;
    const slow = link("slow", async () => {
      calls += 1;
      throw new SwarmError("timeout", "TIMEOUT", "call timed out: math.add");
    });
    const healthy = link("healthy", async () => {
      calls += 1;
      return 7;
    });

    await assert.rejects(
      balancer.invoke("math", "add", [1, 2], 10, 8, undefined, undefined, [
        slow,
        healthy,
      ]),
      (err: SwarmError) => err.kind === "timeout" && err.retriable === false,
    );
    assert.equal(calls, 1);
  });

  test("invoke passes a reduced timeout to retried calls", async () => {
    const balancer = new Balancer();
    const seen: number[] = [];
    const slow = {
      ...link("slow", async () => {
        throw new SwarmError("failed", "CLOSED", "link is closed", true);
      }),
      call: (...args: unknown[]) => {
        seen.push(args[4] as number);
        return new Promise<never>((_resolve, reject) => {
          setTimeout(
            () =>
              reject(
                new SwarmError("failed", "CLOSED", "link is closed", true),
              ),
            20,
          );
        });
      },
    } as unknown as NodeLink;
    const healthy = {
      ...link("healthy", async () => 7),
      call: (...args: unknown[]) => {
        seen.push(args[4] as number);
        return Promise.resolve(7);
      },
    } as unknown as NodeLink;

    await balancer.invoke(
      "math",
      "add",
      [1, 2],
      1000,
      8,
      undefined,
      undefined,
      [slow, healthy],
    );

    assert.equal(seen.length, 2);
    assert.ok(seen[0] <= 1000);
    assert.ok(seen[1] < seen[0]);
  });

  test("invoke stops retrying when the timeout budget is exhausted", async () => {
    const balancer = new Balancer();
    let calls = 0;
    const slow = link(
      "slow",
      () =>
        new Promise<never>((_resolve, reject) => {
          calls += 1;
          setTimeout(
            () =>
              reject(
                new SwarmError(
                  "timeout",
                  "TIMEOUT",
                  "call timed out: math.add",
                ),
              ),
            50,
          );
        }),
    );
    const healthy = link("healthy", async () => {
      calls += 1;
      return 7;
    });

    await assert.rejects(
      balancer.invoke("math", "add", [], 20, 8, undefined, undefined, [
        slow,
        healthy,
      ]),
      (err: SwarmError) => err.kind === "timeout",
    );
    assert.equal(calls, 1);
  });

  test("invoke rejects with timeout immediately when no budget remains", async () => {
    const balancer = new Balancer();
    let calls = 0;
    const slow = link("slow", async () => {
      calls += 1;
      throw new SwarmError("timeout", "TIMEOUT", "call timed out: math.add");
    });
    const healthy = link("healthy", async () => {
      calls += 1;
      return 7;
    });

    await assert.rejects(
      balancer.invoke("math", "add", [], 0, 8, undefined, undefined, [
        slow,
        healthy,
      ]),
      (err: SwarmError) => err.kind === "timeout",
    );
    assert.equal(calls, 0);
  });
});
