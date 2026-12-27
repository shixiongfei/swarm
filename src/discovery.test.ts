/*
 * discovery.test.ts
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
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Discovery } from "./discovery.ts";
import { createEpoch } from "./epoch.ts";
import { SwarmError } from "./errors.ts";
import type { DiscoveryOptions } from "./discovery.ts";
import type { MulticastOptions } from "./multicast.ts";

function makeDiscovery(
  discovery?: boolean | DiscoveryOptions,
  multicast?: MulticastOptions,
) {
  const errors: Error[] = [];
  const ready: string[] = [];

  const instance = new Discovery({
    epoch: createEpoch(),
    nodeId: "self",
    cluster: `discovery-${randomUUID()}`,
    secret: "",
    multicast,
    discovery,
    learn: () => {},
    self: () => [],
    accept: () => {},
    endpoints: () => {},
    onError: (error) => errors.push(error as Error),
    onReady: (directory) => ready.push(directory),
  });

  return { discovery: instance, errors, ready };
}

async function tempDir() {
  return mkdtemp(join(tmpdir(), "swarm-discovery-"));
}

describe("Discovery", () => {
  test("starts nothing without configuration", async () => {
    const { discovery, errors, ready } = makeDiscovery();

    await discovery.startUnix();

    assert.deepEqual(errors, []);
    assert.deepEqual(ready, []);
    assert.equal(discovery.unixActive, false);
    assert.equal(discovery.multicastActive, false);

    discovery.close();
  });

  test("rejects invalid discovery and multicast options", () => {
    for (const interval of [0, -1, NaN, Infinity]) {
      assert.throws(
        () => makeDiscovery({ interval }),
        (err: SwarmError) => err.code === "INVALID_TIMEOUT",
      );
      assert.throws(
        () => makeDiscovery(true, { interval }),
        (err: SwarmError) => err.code === "INVALID_TIMEOUT",
      );
    }

    const rejected = (err: SwarmError) =>
      err.kind === "rejected" && err.code === "REJECTED";

    const invalid: unknown[] = [
      { family: 5 },
      { group: "not-an-ip" },
      { group: "127.0.0.1" },
      { group: "ff02::1" },
      { family: 6, group: "239.83.104.105" },
      { port: 0 },
      { port: 65536 },
      { port: 1.5 },
      { ttl: -1 },
      { ttl: 256 },
      { interface: "eth0" },
      { interface: "::1" },
      { family: 6, interface: "127.0.0.1" },
    ];

    for (const multicast of invalid) {
      assert.throws(
        () => makeDiscovery(undefined, multicast as MulticastOptions),
        rejected,
      );
    }
  });

  test("reports the directory once the unix socket is listening", async (t) => {
    const root = await tempDir();
    const { discovery, errors, ready } = makeDiscovery({ dir: root });

    t.after(async () => {
      discovery.close();
      await rm(root, { recursive: true, force: true });
    });

    await discovery.startUnix();

    assert.deepEqual(errors, []);
    assert.equal(ready.length, 1);
    assert.equal(typeof ready[0], "string");
    assert.equal(discovery.unixActive, true);
  });

  test("starts only once", async (t) => {
    const root = await tempDir();
    const { discovery, ready } = makeDiscovery({ dir: root });

    t.after(async () => {
      discovery.close();
      await rm(root, { recursive: true, force: true });
    });

    await discovery.startUnix();
    await discovery.startUnix();

    assert.equal(ready.length, 1);
  });

  test("stops listening after close", async (t) => {
    const root = await tempDir();
    const { discovery } = makeDiscovery({ dir: root });

    t.after(() => rm(root, { recursive: true, force: true }));

    await discovery.startUnix();
    assert.equal(discovery.unixActive, true);

    discovery.close();
    assert.equal(discovery.unixActive, false);
  });

  test("reports an error when the directory is unusable", async (t) => {
    const root = await tempDir();
    const dir = join(root, "not-a-directory");

    await writeFile(dir, "");

    const { discovery, errors, ready } = makeDiscovery({ dir });

    t.after(async () => {
      discovery.close();
      await rm(root, { recursive: true, force: true });
    });

    await discovery.startUnix();

    assert.equal(errors.length, 1);
    assert.equal(errors[0] instanceof Error, true);
    assert.deepEqual(ready, []);
    assert.equal(discovery.unixActive, false);
  });

  test("does not start either transport after close", async (t) => {
    const root = await tempDir();
    const errors: Error[] = [];
    const ready: string[] = [];
    const discovery = new Discovery({
      epoch: createEpoch(),
      nodeId: "self",
      cluster: `discovery-${randomUUID()}`,
      secret: "",
      discovery: { dir: root },
      multicast: {},
      learn: () => {},
      self: () => [],
      accept: () => {},
      endpoints: () => {},
      onError: (error) => errors.push(error as Error),
      onReady: (directory) => ready.push(directory),
    });

    t.after(() => rm(root, { recursive: true, force: true }));

    discovery.close();

    await discovery.startMulticast();
    await discovery.startUnix();

    assert.deepEqual(errors, []);
    assert.deepEqual(ready, []);
    assert.equal(discovery.multicastActive, false);
    assert.equal(discovery.unixActive, false);
  });
});
