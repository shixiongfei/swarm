/*
 * unixdiscovery.test.ts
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
import {
  mkdtemp,
  readdir,
  rename,
  rm,
  stat,
  unlink,
  utimes,
  writeFile,
} from "node:fs/promises";
import { connect, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { waitFor } from "./testutil.ts";
import { createEpoch } from "./epoch.ts";
import { UnixDiscovery } from "./unixdiscovery.ts";
import type { DiscoveryEndpoint } from "./discovery.ts";

const isWindows = process.platform === "win32";

function markerName(nodeId: string) {
  return `${nodeId}.sock`;
}

async function tempDir() {
  return mkdtemp(join(tmpdir(), "swarm-unix-"));
}

async function exists(path: string) {
  try {
    await stat(path);
    return true;
  } catch {
    return false;
  }
}

async function isEmpty(dir: string) {
  try {
    return (await readdir(dir)).length === 0;
  } catch {
    return true;
  }
}

describe("UnixDiscovery", () => {
  test("announces fresh peer endpoints and skips its own marker", async (t) => {
    const dir = await tempDir();
    const a = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(32),
      cluster: "pair",
      secret: "",
      dir,
      interval: 20,
    });
    const b = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "1".repeat(32),
      cluster: "pair",
      secret: "",
      dir,
      interval: 20,
    });
    let latestA: DiscoveryEndpoint[] = [];
    let latestB: DiscoveryEndpoint[] = [];

    t.after(() => {
      a.close();
      b.close();
      return rm(dir, { recursive: true, force: true });
    });

    a.events.on("endpoints", (endpoints) => (latestA = endpoints));
    b.events.on("endpoints", (endpoints) => (latestB = endpoints));

    await a.open();
    await b.open();

    const markerA = join(dir, markerName("0".repeat(32)));
    const markerB = join(dir, markerName("1".repeat(32)));

    await waitFor(
      () =>
        latestA.some((endpoint) => endpoint.addr === markerB) &&
        latestB.some((endpoint) => endpoint.addr === markerA),
    );

    assert.equal(
      latestA.some((endpoint) => endpoint.addr === markerA),
      false,
    );
    assert.equal(
      latestB.some((endpoint) => endpoint.addr === markerB),
      false,
    );

    const peerA = latestB.find((endpoint) => endpoint.addr === markerA);
    const peerB = latestA.find((endpoint) => endpoint.addr === markerB);

    assert.equal(peerA?.nodeId, "0".repeat(32));
    assert.equal(peerB?.nodeId, "1".repeat(32));
    assert.equal(typeof peerA?.target, "string");
    assert.equal(typeof peerB?.target, "string");
    assert.equal(latestA.length, 1);
    assert.equal(latestB.length, 1);
  });

  test("removes its socket file on close but keeps a given directory", async (t) => {
    const root = await tempDir();
    const dir = join(root, "cluster");
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(32),
      cluster: "close",
      secret: "",
      dir,
      interval: 1000,
    });

    t.after(() => rm(root, { recursive: true, force: true }));

    await discovery.open();

    assert.equal(discovery.active, true);

    if (!isWindows) {
      assert.equal((await stat(dir)).mode & 0o777, 0o700);
    }

    const names = await readdir(dir);

    assert.equal(names.length, 1);

    if (!isWindows) {
      assert.equal((await stat(join(dir, names[0]))).mode & 0o777, 0o600);
    }

    discovery.close();

    assert.equal(discovery.active, false);
    await waitFor(() => isEmpty(dir));
    assert.equal(await exists(dir), true);
  });

  test("announces markers that are not stale yet and keeps them", async (t) => {
    const dir = await tempDir();
    const fresh = join(dir, markerName("e".repeat(32)));
    const recent = join(dir, markerName("f".repeat(32)));
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(32),
      cluster: "fresh",
      secret: "",
      dir,
      interval: 20,
    });
    let latest: DiscoveryEndpoint[] = [];

    t.after(() => {
      discovery.close();
      return rm(dir, { recursive: true, force: true });
    });

    discovery.events.on("endpoints", (endpoints) => (latest = endpoints));

    await writeFile(fresh, "");
    await writeFile(recent, "");

    const past = new Date(Date.now() - 1000);

    await utimes(recent, past, past);
    await discovery.open();
    await waitFor(
      () =>
        latest.some((endpoint) => endpoint.addr === fresh) &&
        latest.some((endpoint) => endpoint.addr === recent),
    );

    assert.equal(await exists(fresh), true);
    assert.equal(await exists(recent), true);
  });

  test("refreshes its own marker so peers never reap a live node", async (t) => {
    const dir = await tempDir();
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(32),
      cluster: "refresh",
      secret: "",
      dir,
      interval: 20,
    });

    t.after(() => {
      discovery.close();
      return rm(dir, { recursive: true, force: true });
    });

    await discovery.open();

    const marker = join(dir, markerName("0".repeat(32)));
    const past = new Date(Date.now() - 60000);

    await utimes(marker, past, past);
    await delay(120);

    assert.ok(Date.now() - (await stat(marker)).mtimeMs < 5000);
    assert.equal(discovery.active, true);

    await unlink(marker);
    await waitFor(() => exists(marker));

    assert.ok(Date.now() - (await stat(marker)).mtimeMs < 5000);

    if (!isWindows) {
      const socket = connect(marker);

      await new Promise<void>((resolve, reject) => {
        socket.once("connect", () => resolve());
        socket.once("error", reject);
      });
      socket.destroy();
    }
  });

  test("scales the stale threshold with the scan interval", () => {
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(32),
      cluster: "scale",
      secret: "",
      interval: 60000,
    });
    const probe = discovery as unknown as { staleAfter: number };

    assert.ok(probe.staleAfter >= 60000 * 3);
  });

  test("skips a stale marker without removing it and recovers when refreshed", async (t) => {
    const dir = await tempDir();
    const stale = join(dir, markerName("f".repeat(32)));
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(32),
      cluster: "reap",
      secret: "",
      dir,
      interval: 20,
    });
    let latest: DiscoveryEndpoint[] = [];

    t.after(() => {
      discovery.close();
      return rm(dir, { recursive: true, force: true });
    });

    discovery.events.on("endpoints", (endpoints) => (latest = endpoints));

    await writeFile(stale, "");

    const past = new Date(Date.now() - 60000);

    await utimes(stale, past, past);
    await discovery.open();

    assert.equal(
      latest.some((endpoint) => endpoint.addr === stale),
      false,
    );
    assert.equal(await exists(stale), true);

    const now = new Date();

    await utimes(stale, now, now);
    await waitFor(() => latest.some((endpoint) => endpoint.addr === stale));

    assert.equal(await exists(stale), true);

    const fresh = join(dir, markerName("a".repeat(32)));

    await writeFile(fresh, "");
    await waitFor(() => latest.some((endpoint) => endpoint.addr === fresh));

    const seen: boolean[] = [];
    const off = discovery.events.on("endpoints", (endpoints) =>
      seen.push(endpoints.some((endpoint) => endpoint.addr === fresh)),
    );

    await unlink(fresh);
    await waitFor(() => seen.length >= 3 && seen.some((present) => !present));
    off();

    assert.equal(seen[0], true);
    assert.equal(seen.slice(1).every(Boolean), false);
  });

  test(
    "reclaims its own socket file left by a crashed instance",
    { skip: isWindows },
    async (t) => {
      const dir = await tempDir();
      const marker = join(dir, markerName("0".repeat(32)));
      const parked = join(dir, "parked");
      const server = createServer();

      await new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(marker, () => {
          server.off("error", reject);
          resolve();
        });
      });

      await rename(marker, parked);
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await rename(parked, marker);

      assert.equal(await exists(marker), true);

      const discovery = new UnixDiscovery({
        epoch: createEpoch(),
        nodeId: "0".repeat(32),
        cluster: "reclaim",
        secret: "",
        dir,
        interval: 1000,
      });

      t.after(() => {
        discovery.close();
        return rm(dir, { recursive: true, force: true });
      });

      await discovery.open();

      assert.equal(discovery.active, true);
    },
  );

  test("derives a private directory from the cluster", async (t) => {
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(32),
      cluster: `dir-${Date.now()}`,
      secret: "",
      interval: 1000,
    });

    t.after(() => discovery.close());

    await discovery.open();

    assert.match(discovery.dir, /swarm[\\/][0-9a-f]{12}$/);

    if (!isWindows) {
      assert.equal((await stat(discovery.dir)).mode & 0o777, 0o700);
    }

    const dir = discovery.dir;

    discovery.close();

    await waitFor(async () => !(await exists(dir)));
  });

  test(
    "publishes a marker file next to the named pipe on windows",
    { skip: !isWindows },
    async (t) => {
      const dir = await tempDir();
      const discovery = new UnixDiscovery({
        epoch: createEpoch(),
        nodeId: "0".repeat(32),
        cluster: "pipe",
        secret: "",
        dir,
        interval: 1000,
      });

      t.after(() => {
        discovery.close();
        return rm(dir, { recursive: true, force: true });
      });

      await discovery.open();

      assert.equal(discovery.active, true);

      const names = await readdir(dir);

      assert.equal(names.length, 1);
      assert.equal((await stat(join(dir, names[0]))).isFile(), true);
    },
  );

  test("close during scan stops it from announcing endpoints", async (t) => {
    const dir = await tempDir();
    const peer = join(dir, markerName("f".repeat(32)));
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(32),
      cluster: "scan-race",
      secret: "",
      dir,
      interval: 60000,
    });
    let announced = 0;

    discovery.events.on("endpoints", () => (announced += 1));
    await writeFile(peer, "");

    const probe = discovery as unknown as { scan: () => Promise<void> };

    t.after(async () => {
      discovery.close();
      await rm(dir, { recursive: true, force: true });
    });

    const scanning = probe.scan();

    discovery.close();
    await scanning;
    await delay(100);

    assert.equal(announced, 0);
  });

  test("leaves nothing behind when closed during open", async (t) => {
    const dir = await tempDir();
    const lateDir = await tempDir();
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "f".repeat(32),
      cluster: "race",
      secret: "",
      dir,
      interval: 20,
    });
    const late = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "e".repeat(32),
      cluster: "race",
      secret: "",
      dir: lateDir,
      interval: 20,
    });
    const probe = discovery as unknown as {
      scan: () => Promise<void>;
      timer?: ReturnType<typeof setInterval>;
    };

    t.after(async () => {
      if (probe.timer !== undefined) {
        clearInterval(probe.timer);
      }

      discovery.close();
      late.close();
      await rm(dir, { recursive: true, force: true });
      await rm(lateDir, { recursive: true, force: true });
    });

    let release!: () => void;
    let entered!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const started = new Promise<void>((resolve) => (entered = resolve));

    probe.scan = async () => {
      entered();
      await gate;
    };

    const opening = discovery.open();

    await started;
    discovery.close();
    release();
    await opening;

    assert.equal(probe.timer, undefined);

    const pending = late.open();

    late.close();
    await pending;

    assert.equal(late.active, false);
    assert.equal(await isEmpty(lateDir), true);
  });

  test("a throwing error listener reaches the configured onError", async (t) => {
    const dir = await tempDir();
    const errors: unknown[] = [];
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "a".repeat(32),
      cluster: "unix",
      secret: "",
      dir,
      onError: (error) => errors.push(error),
    });

    t.after(async () => {
      discovery.close();
      await rm(dir, { recursive: true, force: true });
    });

    discovery.events.on("error", () => {
      throw new Error("boom-unix");
    });
    discovery.events.emit("error", new Error("inner"));

    assert.deepEqual(
      errors.map((error) => (error as Error).message),
      ["boom-unix"],
    );
  });
});
