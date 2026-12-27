/*
 * address.test.ts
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
  isAdvertisable,
  isLoopback,
  normalizePath,
  parseUrl,
} from "./address.ts";
import type { SwarmError } from "./errors.ts";

describe("parseUrl and address helpers", () => {
  test("isLoopback matches loopback hosts only", () => {
    for (const host of [
      "localhost",
      "127.0.0.1",
      "127.1.2.3",
      "::1",
      "::ffff:127.0.0.1",
      "2130706433",
      "0x7f000001",
      "::ffff:7f00:1",
    ]) {
      assert.equal(isLoopback(host), true, host);
    }

    for (const host of [
      "0.0.0.0",
      "::",
      "192.168.0.9",
      "10.0.0.1",
      undefined,
    ]) {
      assert.equal(isLoopback(host), false, String(host));
    }
  });

  test("isAdvertisable rejects wildcard hosts only", () => {
    for (const host of ["0.0.0.0", "::", "::ffff:0:0"]) {
      assert.equal(isAdvertisable(host), false, host);
    }

    for (const host of ["127.0.0.1", "::1", "192.168.0.9"]) {
      assert.equal(isAdvertisable(host), true, host);
    }
  });

  test("parseUrl normalizes tcp, ws, and wss urls", () => {
    assert.deepEqual(parseUrl("tcp://127.0.0.1:9000"), {
      protocol: "tcp:",
      secure: false,
      host: "127.0.0.1",
      port: 9000,
      portOmitted: false,
      pathOmitted: true,
      path: "/",
      origin: "tcp://127.0.0.1:9000",
      address: "tcp://127.0.0.1:9000",
    });

    assert.deepEqual(parseUrl("ws://example.com/ws"), {
      protocol: "ws:",
      secure: false,
      host: "example.com",
      port: 80,
      portOmitted: true,
      pathOmitted: false,
      path: "/ws",
      origin: "ws://example.com:80",
      address: "ws://example.com:80/ws",
    });

    assert.deepEqual(parseUrl("wss://[::1]:9443/a/b/"), {
      protocol: "ws:",
      secure: true,
      host: "::1",
      port: 9443,
      portOmitted: false,
      pathOmitted: false,
      path: "/a/b",
      origin: "wss://[::1]:9443",
      address: "wss://[::1]:9443/a/b",
    });

    assert.equal(parseUrl("tcp://user:p%40ss@127.0.0.1:9000").host, "127.0.0.1");

    assert.equal(parseUrl("wss://Example.com").address, "wss://example.com:443");
    assert.equal(
      parseUrl("wss://example.com:443/").address,
      "wss://example.com:443",
    );
    assert.equal(
      parseUrl("ws://example.com/ws/").address,
      "ws://example.com:80/ws",
    );
    assert.equal(
      parseUrl(new URL("wss://example.com/a?x=1")).address,
      "wss://example.com:443/a?x=1",
    );
    assert.equal(
      parseUrl("wss://example.com/a?x=1").origin,
      "wss://example.com:443",
    );
    assert.equal(parseUrl("ws://example.com").pathOmitted, true);
    assert.equal(parseUrl("ws://example.com?x=1").pathOmitted, true);
    assert.equal(parseUrl("ws://example.com/").pathOmitted, false);
    assert.equal(parseUrl(new URL("ws://example.com")).pathOmitted, true);
    assert.equal(parseUrl(new URL("ws://example.com//")).pathOmitted, false);
  });

  test("parseUrl rejects malformed urls", () => {
    const rejects = (url: string, message: string) => {
      assert.throws(
        () => parseUrl(url),
        (err: SwarmError) =>
          err.kind === "rejected" &&
          err.code === "REJECTED" &&
          err.message === message,
        url,
      );
    };

    rejects("not a url", "invalid url");
    rejects("http://127.0.0.1:1", "invalid url: http://127.0.0.1:1");
    rejects("tcp://127.0.0.1", "invalid url: tcp://127.0.0.1");
    rejects("tcp://127.0.0.1:1/path", "tcp url does not support a path");
    rejects("ws://127.0.0.1:1/ws#frag", "url does not support a fragment");
  });

  test("normalizePath adds a leading slash and trims a trailing one", () => {
    assert.equal(normalizePath(undefined), "/");
    assert.equal(normalizePath(""), "/");
    assert.equal(normalizePath("/"), "/");
    assert.equal(normalizePath("ws"), "/ws");
    assert.equal(normalizePath("/ws"), "/ws");
    assert.equal(normalizePath("/ws/"), "/ws");
  });
});
