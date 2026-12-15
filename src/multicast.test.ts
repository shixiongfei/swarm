/*
 * multicast.test.ts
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
import { createSocket } from "node:dgram";
import { Multicast } from "./multicast.ts";
import { createEpoch } from "./epoch.ts";
import { sign } from "./jwt.ts";
import { freeUdpPort, within } from "./testutil.ts";
import type { PeerEntry } from "./envelope.ts";

describe("Multicast", () => {
  test("exchanges announcements within a cluster", async (t) => {
    const port = await freeUdpPort();
    const options = {
      port,
      interval: 50,
      interface: "127.0.0.1",
      secret: "",
    };

    const a = new Multicast({ epoch: createEpoch(), cluster: "multicast", nodeId: "a", ...options });
    const b = new Multicast({ epoch: createEpoch(), cluster: "multicast", nodeId: "b", ...options });

    t.after(() => {
      a.close();
      b.close();
    });

    const learned = new Promise<PeerEntry[]>((resolve) =>
      a.events.on("peers", (entries) => {
        if (entries[0].id === "b") {
          resolve(entries);
        }
      }),
    );

    try {
      await a.open(() => [{ id: "a", addr: "tcp://127.0.0.1:1", startup: 1 }]);
      await b.open(() => [{ id: "b", addr: "tcp://127.0.0.1:2", startup: 2 }]);
    } catch {
      t.skip("multicast is not available");
      return;
    }

    const entries = await within(learned, 1000);

    if (entries === undefined) {
      t.skip("multicast packets are not delivered");
      return;
    }

    assert.deepEqual(entries, [
      { id: "b", addr: "tcp://127.0.0.1:2", startup: 2 },
    ]);
  });

  test("ignores foreign and malformed announcements", async (t) => {
    const port = await freeUdpPort();
    const multicast = new Multicast({
      epoch: createEpoch(),
      cluster: "multicast",
      nodeId: "a",
      secret: "",
      port,
      interval: 50,
      interface: "127.0.0.1",
    });
    const sender = createSocket("udp4");

    t.after(() => {
      multicast.close();
      sender.close();
    });

    await new Promise<void>((resolve) => sender.bind(0, "0.0.0.0", resolve));

    sender.setMulticastInterface("127.0.0.1");

    try {
      await multicast.open(() => []);
    } catch {
      t.skip("multicast is not available");
      return;
    }

    const probe = new Promise<PeerEntry[]>((resolve) =>
      multicast.events.on("peers", resolve),
    );

    sender.send(
      JSON.stringify({
        t: "advertise",
        cluster: "multicast",
        from: "probe",
        addr: "tcp://127.0.0.1:1",
        startup: 1,
        sig: sign("", {
          cluster: "multicast",
          from: "probe",
          addr: "tcp://127.0.0.1:1",
          startup: 1,
        }),
      }),
      port,
      "239.83.104.105",
    );

    if ((await within(probe, 500)) === undefined) {
      t.skip("multicast packets are not delivered");
      return;
    }

    const leaked = new Promise<PeerEntry[]>((resolve) =>
      multicast.events.on("peers", resolve),
    );

    sender.send(
      JSON.stringify({
        t: "advertise",
        cluster: "other",
        from: "x",
        addr: "tcp://127.0.0.1:1",
        startup: 1,
        sig: sign("", {
          cluster: "other",
          from: "x",
          addr: "tcp://127.0.0.1:1",
          startup: 1,
        }),
      }),
      port,
      "239.83.104.105",
    );
    sender.send("not json", port, "239.83.104.105");

    sender.send(
      JSON.stringify({
        t: "advertise",
        cluster: "multicast",
        from: "no-startup",
        addr: "tcp://127.0.0.1:1",
        sig: sign("", {
          cluster: "multicast",
          from: "no-startup",
          addr: "tcp://127.0.0.1:1",
        }),
      }),
      port,
      "239.83.104.105",
    );

    sender.send(
      JSON.stringify({
        t: "advertise",
        cluster: "multicast",
        from: "fractional-startup",
        addr: "tcp://127.0.0.1:1",
        startup: 1.5,
        sig: sign("", {
          cluster: "multicast",
          from: "fractional-startup",
          addr: "tcp://127.0.0.1:1",
          startup: 1.5,
        }),
      }),
      port,
      "239.83.104.105",
    );

    sender.send(
      JSON.stringify({
        t: "advertise",
        cluster: "multicast",
        from: "bogus-addr",
        addr: "bogus",
        startup: 1,
        sig: sign("", {
          cluster: "multicast",
          from: "bogus-addr",
          addr: "bogus",
          startup: 1,
        }),
      }),
      port,
      "239.83.104.105",
    );

    assert.equal(await within(leaked, 300), undefined);

    const received = new Promise<PeerEntry[]>((resolve) =>
      multicast.events.on("peers", resolve),
    );

    sender.send(
      JSON.stringify({
        t: "advertise",
        cluster: "multicast",
        from: "x",
        addr: "tcp://127.0.0.1:1",
        startup: 1,
        sig: sign("", {
          cluster: "multicast",
          from: "x",
          addr: "tcp://127.0.0.1:1",
          startup: 1,
        }),
      }),
      port,
      "239.83.104.105",
    );

    assert.deepEqual(await within(received, 500), [
      { id: "x", addr: "tcp://127.0.0.1:1", startup: 1 },
    ]);
  });

  test("enforces the cluster secret", async (t) => {
    const port = await freeUdpPort();
    const multicast = new Multicast({
      epoch: createEpoch(),
      cluster: "multicast",
      nodeId: "a",
      secret: "s3cret",
      port,
      interval: 50,
      interface: "127.0.0.1",
    });
    const sender = createSocket("udp4");

    t.after(() => {
      multicast.close();
      sender.close();
    });

    await new Promise<void>((resolve) => sender.bind(0, "0.0.0.0", resolve));

    sender.setMulticastInterface("127.0.0.1");

    try {
      await multicast.open(() => []);
    } catch {
      t.skip("multicast is not available");
      return;
    }

    const claims = {
      cluster: "multicast",
      from: "x",
      addr: "tcp://127.0.0.1:1",
      startup: 1,
      passive: "leaf" as const,
    };
    const send = (addr: string, secret: string) =>
      sender.send(
        JSON.stringify({
          t: "advertise",
          cluster: claims.cluster,
          from: claims.from,
          addr,
          startup: claims.startup,
          passive: claims.passive,
          sig: sign(secret, claims),
        }),
        port,
        "239.83.104.105",
      );

    const accepted = new Promise<PeerEntry[]>((resolve) =>
      multicast.events.on("peers", resolve),
    );

    send(claims.addr, "s3cret");

    const entries = await within(accepted, 500);

    if (entries === undefined) {
      t.skip("multicast packets are not delivered");
      return;
    }

    assert.deepEqual(entries, [
      { id: "x", addr: claims.addr, startup: 1, passive: "leaf" },
    ]);

    const rejected = new Promise<PeerEntry[]>((resolve) =>
      multicast.events.on("peers", resolve),
    );

    send("tcp://127.0.0.1:2", "s3cret");
    send(claims.addr, "other");

    sender.send(
      JSON.stringify({
        t: "advertise",
        cluster: claims.cluster,
        from: claims.from,
        addr: claims.addr,
        startup: claims.startup,
      }),
      port,
      "239.83.104.105",
    );

    assert.equal(await within(rejected, 300), undefined);
  });

  test("exchanges announcements over IPv6", async (t) => {
    const port = await freeUdpPort(6);
    const options = {
      family: 6 as const,
      port,
      interval: 50,
      secret: "",
    };

    const a = new Multicast({ epoch: createEpoch(), cluster: "multicast", nodeId: "a", ...options });
    const b = new Multicast({ epoch: createEpoch(), cluster: "multicast", nodeId: "b", ...options });

    t.after(() => {
      a.close();
      b.close();
    });

    const learned = new Promise<PeerEntry[]>((resolve) =>
      a.events.on("peers", (entries) => {
        if (entries[0].id === "b") {
          resolve(entries);
        }
      }),
    );

    try {
      await a.open(() => [{ id: "a", addr: "tcp://[::1]:1", startup: 1 }]);
      await b.open(() => [{ id: "b", addr: "tcp://[::1]:2", startup: 2 }]);
    } catch {
      t.skip("IPv6 multicast is not available");
      return;
    }

    const entries = await within(learned, 1000);

    if (entries === undefined) {
      t.skip("IPv6 multicast packets are not delivered");
      return;
    }

    assert.deepEqual(entries, [{ id: "b", addr: "tcp://[::1]:2", startup: 2 }]);
  });

  test("close is idempotent", async (t) => {
    const port = await freeUdpPort();
    const multicast = new Multicast({
      epoch: createEpoch(),
      cluster: "multicast",
      nodeId: "a",
      secret: "",
      port,
      interface: "127.0.0.1",
    });

    t.after(() => multicast.close());

    try {
      await multicast.open(() => []);
    } catch {
      t.skip("multicast is not available");
      return;
    }

    multicast.close();

    assert.equal(multicast.active, false);
    assert.doesNotThrow(() => multicast.close());
  });

  test("settles an open that is closed before the socket binds", async (t) => {
    const port = await freeUdpPort();
    const multicast = new Multicast({
      epoch: createEpoch(),
      cluster: "multicast",
      nodeId: "a",
      secret: "",
      port,
      interface: "127.0.0.1",
    });

    t.after(() => multicast.close());

    const opening = multicast.open(() => []);

    multicast.close();

    const settled = await within(
      opening.then(
        () => "settled",
        () => "settled",
      ),
      1_000,
    );

    assert.equal(settled, "settled");
    assert.equal(multicast.active, false);
  });

  test("recovers after a socket error", async (t) => {
    const port = await freeUdpPort();
    const multicast = new Multicast({
      epoch: createEpoch(),
      cluster: "multicast-recover",
      nodeId: "a",
      secret: "",
      port,
      interval: 50,
      interface: "127.0.0.1",
    });

    t.after(() => multicast.close());

    try {
      await multicast.open(() => []);
    } catch {
      t.skip("multicast is not available");
      return;
    }

    const internals = multicast as unknown as {
      socket?: {
        emit: (event: string, err: Error) => void;
        address: () => { port: number };
      };
    };
    const first = internals.socket;

    assert.notEqual(first, undefined);

    first?.emit("error", new Error("socket failure"));

    const recovered = await within(
      new Promise<boolean>((resolve) => {
        const check = () => {
          const socket = internals.socket;

          if (socket !== undefined && socket !== first) {
            try {
              if (socket.address().port === port) {
                resolve(true);
                return;
              }
            } catch {
              // the replacement socket is still binding
            }
          }

          setTimeout(check, 10);
        };

        check();
      }),
      1000,
    );

    assert.equal(recovered, true);
  });

  test("a throwing peers listener reaches the configured onError", () => {
    const errors: unknown[] = [];
    const multicast = new Multicast({
      epoch: createEpoch(),
      cluster: "multicast",
      nodeId: "a",
      secret: "",
      onError: (error) => errors.push(error),
    });

    multicast.events.on("peers", () => {
      throw new Error("boom-peers");
    });
    multicast.events.emit("peers", []);

    assert.deepEqual(
      errors.map((error) => (error as Error).message),
      ["boom-peers"],
    );

    multicast.close();
  });

  test("a parent abort keeps a new socket from opening", async () => {
    const root = createEpoch();
    const multicast = new Multicast({
      epoch: root.child(),
      cluster: "multicast",
      nodeId: "a",
      secret: "",
      port: await freeUdpPort(),
    });

    root.abort();
    await multicast.open(() => []);

    assert.equal(multicast.active, false);

    multicast.close();
  });
});
