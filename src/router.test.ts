/*
 * router.test.ts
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
import { NodeLocal } from "./nodelocal.ts";
import { Router } from "./router.ts";
import { SwarmError } from "./errors.ts";
import type { NodeLink } from "./nodelink.ts";
import type { Instance } from "./registry.ts";
import { instanceMeta, register } from "./testutil.ts";

type Call = {
  peer: string;
  service: string;
  method: string;
  args: unknown[];
  timeout: number;
  ttl: number | undefined;
  target: string | undefined;
};

function fakeLink(
  peerId: string,
  services: string[],
  result: (call: Call) => unknown = () => "ok",
) {
  const calls: Call[] = [];

  const link = {
    peerId,
    transport: "tcp" as const,
    latency: 1,
    calls,
    owned(service: string, target?: string) {
      return (
        services.includes(service) &&
        (target === undefined || target === peerId)
      );
    },
    async call(
      peer: string,
      service: string,
      method: string,
      args: unknown[],
      timeout: number,
      ttl: number | undefined,
      target: string | undefined,
    ) {
      const call = { peer, service, method, args, timeout, ttl, target };

      calls.push(call);

      return result(call);
    },
  };

  return link as unknown as NodeLink & { calls: Call[] };
}

function makeRouter(options: {
  local?: NodeLocal;
  links?: NodeLink[];
  hubLinks?: NodeLink[];
  instances?: Instance[];
  maxHops?: number;
  callTimeout?: number;
}) {
  const local = options.local ?? new NodeLocal("self");

  const router = new Router({
    nodeId: "self",
    local,
    maxHops: options.maxHops !== undefined ? options.maxHops : 8,
    callTimeout: options.callTimeout !== undefined ? options.callTimeout : 1000,
    links: () => options.links ?? [],
    hubLinks: () => options.hubLinks ?? [],
    instances: (service) =>
      (options.instances ?? []).filter(
        (instance) => instance.service === service,
      ),
  });

  return { router, local };
}

describe("Router", () => {
  test("invokes a local service when no link serves it", async () => {
    const local = new NodeLocal("self");

    register(local, "math", { add: (_ctx, a: number, b: number) => a + b });

    const { router } = makeRouter({ local, links: [fakeLink("peer", [])] });

    assert.equal(await router.invoke("math", "add", [1, 2]), 3);
  });

  test("targets this node without touching links", async () => {
    const local = new NodeLocal("self");

    register(local, "math", { add: () => 7 });

    const link = fakeLink("peer", ["math"]);
    const { router } = makeRouter({ local, links: [link] });

    assert.equal(
      await router.invoke(
        "math",
        "add",
        [],
        undefined,
        undefined,
        undefined,
        "self",
      ),
      7,
    );
    assert.equal(link.calls.length, 0);
  });

  test("resolves a synchronous local handler", async () => {
    const local = new NodeLocal("self");

    register(local, "math", { add: () => 42 });

    const { router } = makeRouter({ local });
    const controller = new AbortController();

    assert.equal(
      await router.invoke(
        "math",
        "add",
        [],
        undefined,
        undefined,
        undefined,
        undefined,
        controller.signal,
      ),
      42,
    );
  });

  test("does not forward a not-found thrown by a local handler", () => {
    const local = new NodeLocal("self");

    register(local, "boom", {
      fail: () => {
        throw new SwarmError("not-found", "NOT_FOUND", "business missing");
      },
    });

    const remote = fakeLink("peer", ["boom"], () => "remote-success");
    const { router } = makeRouter({ local, links: [remote] });

    assert.throws(
      () => router.invoke("boom", "fail", []),
      (err: SwarmError) =>
        err.kind === "not-found" && err.message === "business missing",
    );
    assert.equal(remote.calls.length, 0);
  });

  test("throws not-found when nothing serves the service", () => {
    const { router } = makeRouter({});

    assert.throws(
      () => router.invoke("nope", "add", []),
      (err: SwarmError) => err.kind === "not-found",
    );
  });

  test("throws not-found when the hop budget is exhausted", () => {
    const link = fakeLink("peer", ["math"]);
    const { router } = makeRouter({ links: [link] });

    assert.throws(
      () => router.invoke("math", "add", [], undefined, 0),
      (err: SwarmError) => err.kind === "not-found",
    );
    assert.equal(link.calls.length, 0);
  });

  test("clamps a ttl above the protocol hop limit", async () => {
    const link = fakeLink("peer", ["math"]);
    const { router } = makeRouter({ links: [link], maxHops: 3 });

    await router.invoke("math", "add", [], undefined, 1000);

    assert.equal(link.calls[0].ttl, 63);
  });

  test("skips the link a call came from", async () => {
    const source = fakeLink("a", ["math"]);
    const other = fakeLink("b", ["math"]);
    const { router } = makeRouter({ links: [source, other] });

    await router.invoke("math", "add", [], undefined, undefined, source);

    assert.equal(source.calls.length, 0);
    assert.equal(other.calls.length, 1);
  });

  test("routes to the link that serves the target node", async () => {
    const a = fakeLink("a", ["math"]);
    const b = fakeLink("b", ["math"]);
    const { router } = makeRouter({ links: [a, b] });

    await router.invoke(
      "math",
      "add",
      [],
      undefined,
      undefined,
      undefined,
      "b",
    );

    assert.equal(a.calls.length, 0);
    assert.equal(b.calls.length, 1);
    assert.equal(b.calls[0].target, "b");
  });

  test("callAll invokes local and remote instances and isolates failures", async () => {
    const local = new NodeLocal("self");
    const failure = new Error("boom");

    register(local, "math", {
      add: () => {
        throw failure;
      },
    });

    const remote = fakeLink("remote", ["math"], (call) =>
      (call.args as number[]).reduce((sum, value) => sum + value, 0),
    );

    const { router } = makeRouter({
      local,
      links: [remote],
      instances: [
        { nodeId: "self", service: "math", meta: instanceMeta },
        { nodeId: "remote", service: "math", meta: instanceMeta },
      ],
    });

    const results = await router.callAll("math", "add", [1, 2]);
    const [selfResult, remoteResult] = results;

    assert.equal(selfResult.nodeId, "self");

    if (selfResult.ok) {
      throw new Error("expected the local instance to fail");
    }

    assert.equal((selfResult.error as SwarmError).code, "FAILED");
    assert.equal((selfResult.error as SwarmError).cause, failure);

    assert.deepEqual(remoteResult, { nodeId: "remote", ok: true, value: 3 });
  });

  test("callAll only calls the instances of the requested service", async () => {
    const link = fakeLink("a", ["math", "echo"]);
    const { router } = makeRouter({
      links: [link],
      instances: [
        { nodeId: "a", service: "math", meta: instanceMeta },
        { nodeId: "b", service: "echo", meta: instanceMeta },
      ],
    });

    const results = await router.callAll("math", "run", []);

    assert.deepEqual(results, [{ nodeId: "a", ok: true, value: "ok" }]);
  });

  test("callAll throws not-found when no instance serves the service", () => {
    const { router } = makeRouter({});

    assert.throws(
      () => router.callAll("missing", "add", []),
      (err: SwarmError) => err.kind === "not-found",
    );
  });

  test("rejects a call whose signal already aborted", async () => {
    let executed = 0;
    const local = new NodeLocal("self");

    register(local, "math", {
      add: () => {
        executed += 1;
        return 1;
      },
    });

    const { router } = makeRouter({ local });
    const controller = new AbortController();

    controller.abort();

    await assert.rejects(
      router.invoke(
        "math",
        "add",
        [],
        undefined,
        undefined,
        undefined,
        undefined,
        controller.signal,
      ),
      (err: SwarmError) => err.kind === "cancelled",
    );

    assert.equal(executed, 0);
  });

  test("charges the hop's elapsed time to the relayed call", async () => {
    const link = fakeLink("peer", ["math"]);
    const { router } = makeRouter({ links: [link] });

    await router.invoke(
      "math",
      "add",
      [],
      200,
      undefined,
      undefined,
      undefined,
      undefined,
      Date.now() - 150,
    );

    assert.ok(link.calls[0].timeout > 0 && link.calls[0].timeout <= 60);
  });

  test("refuses to relay a call whose budget is already spent", async () => {
    const link = fakeLink("peer", ["math"]);
    const { router } = makeRouter({ links: [link] });

    await assert.rejects(
      router.invoke(
        "math",
        "add",
        [],
        200,
        undefined,
        undefined,
        undefined,
        undefined,
        Date.now() - 500,
      ),
      (err: SwarmError) => err.kind === "timeout" && err.code === "TIMEOUT",
    );

    assert.equal(link.calls.length, 0);
  });

  test("charges the hop's elapsed time to a local call", async () => {
    const local = new NodeLocal("self");

    register(local, "math", {
      add: async () => {
        await new Promise((resolve) => setTimeout(resolve, 120));
        return 3;
      },
    });

    const { router } = makeRouter({ local });

    await assert.rejects(
      router.invoke(
        "math",
        "add",
        [],
        200,
        undefined,
        undefined,
        undefined,
        undefined,
        Date.now() - 150,
      ),
      (err: SwarmError) => err.kind === "timeout" && err.code === "TIMEOUT",
    );
  });
});
