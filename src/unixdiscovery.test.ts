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

import { createEpoch } from "./epoch.ts";
import assert from "node:assert/strict";
import { describe, test } from "node:test";
import {
  mkdtemp,
  readdir,
  rename,
  rm,
  stat,
  utimes,
  writeFile,
} from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { UnixDiscovery } from "./unixdiscovery.ts";
import { waitFor } from "./testutil.ts";
import type { Socket } from "node:net";

const isWindows = process.platform === "win32";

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
  test("links a pair of nodes exactly once", async (t) => {
    const dir = await tempDir();
    const a = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(16),
      cluster: "pair",
      secret: "",
      dir,
      interval: 20,
    });
    const b = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "1".repeat(16),
      cluster: "pair",
      secret: "",
      dir,
      interval: 20,
    });
    const sockets: Socket[] = [];

    let accepts = 0;
    let connects = 0;

    t.after(() => {
      a.close();
      b.close();

      for (const socket of sockets) {
        socket.destroy();
      }

      return rm(dir, { recursive: true, force: true });
    });

    for (const discovery of [a, b]) {
      discovery.events.on("accept", (socket) => {
        accepts += 1;
        sockets.push(socket);
      });
      discovery.events.on("connect", (socket) => {
        connects += 1;
        sockets.push(socket);
      });
    }

    await a.open();
    await b.open();

    await waitFor(async () => accepts === 1 && connects === 1);
    await new Promise<void>((resolve) => setTimeout(resolve, 100));

    assert.equal(accepts, 1);
    assert.equal(connects, 1);
  });

  test("removes its socket file on close but keeps a given directory", async (t) => {
    const root = await tempDir();
    const dir = join(root, "cluster");
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(16),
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

  test("keeps markers that are not stale yet even though every dial fails", async (t) => {
    const dir = await tempDir();
    const fresh = join(dir, `${"e".repeat(16)}.sock`);
    const recent = join(dir, `${"f".repeat(16)}.sock`);
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(16),
      cluster: "fresh",
      secret: "",
      dir,
      interval: 20,
    });

    t.after(() => {
      discovery.close();
      return rm(dir, { recursive: true, force: true });
    });

    await writeFile(fresh, "");
    await writeFile(recent, "");

    const past = new Date(Date.now() - 1000);

    await utimes(recent, past, past);
    await discovery.open();
    await delay(300);

    assert.equal(await exists(fresh), true);
    assert.equal(await exists(recent), true);
  });

  test("keeps a stale endpoint until three connections fail", async (t) => {
    const dir = await tempDir();
    const peer = join(dir, `${"f".repeat(16)}.sock`);
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(16),
      cluster: "single-failure",
      secret: "",
      dir,
      interval: 60000,
    });

    t.after(() => {
      discovery.close();
      return rm(dir, { recursive: true, force: true });
    });

    await writeFile(peer, "");

    const past = new Date(Date.now() - 3600000);

    await utimes(peer, past, past);
    await discovery.open();
    await delay(200);

    assert.equal(await exists(peer), true);
  });

  test("refreshes its own marker so peers never reap a live node", async (t) => {
    const dir = await tempDir();
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(16),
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

    const marker = join(dir, `${"0".repeat(16)}.sock`);
    const past = new Date(Date.now() - 60000);

    await utimes(marker, past, past);
    await delay(120);

    assert.ok(Date.now() - (await stat(marker)).mtimeMs < 5000);
    assert.equal(discovery.active, true);
  });

  test("scales the stale threshold with the scan interval", () => {
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(16),
      cluster: "scale",
      secret: "",
      interval: 60000,
    });
    const probe = discovery as unknown as { staleAfter: number };

    assert.ok(probe.staleAfter >= 60000 * 3);
  });

  test("reaps an endpoint left by a dead peer", async (t) => {
    const dir = await tempDir();
    const stale = join(dir, `${"f".repeat(16)}.sock`);
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "0".repeat(16),
      cluster: "reap",
      secret: "",
      dir,
      interval: 20,
    });

    t.after(() => {
      discovery.close();
      return rm(dir, { recursive: true, force: true });
    });

    await writeFile(stale, "");

    const past = new Date(Date.now() - 60000);

    await utimes(stale, past, past);
    await discovery.open();
    await waitFor(async () => !(await exists(stale)));

    assert.equal(await exists(stale), false);
  });

  test(
    "reclaims its own socket file left by a crashed instance",
    { skip: isWindows },
    async (t) => {
      const dir = await tempDir();
      const marker = join(dir, `${"0".repeat(16)}.sock`);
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
        nodeId: "0".repeat(16),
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
      nodeId: "0".repeat(16),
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
        nodeId: "0".repeat(16),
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

  test(
    "close during scan stops it from dialing discovered peers",
    { skip: isWindows },
    async (t) => {
      const dir = await tempDir();
      const peer = join(dir, `${"f".repeat(16)}.sock`);
      let connections = 0;
      const server = createServer((socket) => {
        connections += 1;
        socket.destroy();
      });

      await new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(peer, () => {
          server.off("error", reject);
          resolve();
        });
      });

      const discovery = new UnixDiscovery({
        epoch: createEpoch(),
        nodeId: "0".repeat(16),
        cluster: "scan-race",
        secret: "",
        dir,
        interval: 60000,
      });
      const probe = discovery as unknown as { scan: () => Promise<void> };

      t.after(async () => {
        discovery.close();
        await new Promise<void>((resolve) => server.close(() => resolve()));
        await rm(dir, { recursive: true, force: true });
      });

      const scanning = probe.scan();

      discovery.close();
      await scanning;
      await delay(100);

      assert.equal(connections, 0);
    },
  );

  test("leaves nothing behind when closed during open", async (t) => {
    const dir = await tempDir();
    const lateDir = await tempDir();
    const discovery = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "f".repeat(16),
      cluster: "race",
      secret: "",
      dir,
      interval: 20,
    });
    const late = new UnixDiscovery({
      epoch: createEpoch(),
      nodeId: "e".repeat(16),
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
      nodeId: "node-a",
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
