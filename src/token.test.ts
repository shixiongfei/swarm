/*
 * token.test.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import { describe, test } from "node:test";
import { signToken, verifyToken } from "./token.ts";
import { sign } from "./jwt.ts";

describe("token", () => {
  test("verifies the signer and the node the token names", async () => {
    const token = await signToken("s3cret", "peer");
    const [header, payload, signature] = token.split(".");
    const forged = `${header}.${payload}x.${signature}`;

    assert.equal(await verifyToken(token, "s3cret", "peer"), true);
    assert.equal(await verifyToken(token, "s3cret", "other"), false);
    assert.equal(await verifyToken(token, "wrong-secret", "peer"), false);
    assert.equal(await verifyToken(forged, "s3cret", "peer"), false);
  });

  test("rejects a malformed token", async () => {
    assert.equal(await verifyToken(undefined, "s3cret", "peer"), false);
    assert.equal(await verifyToken("", "s3cret", "peer"), false);
    assert.equal(await verifyToken("a.b", "s3cret", "peer"), false);
    assert.equal(await verifyToken("a.b.c", "s3cret", "peer"), false);

    const base64url = (data: string) => Buffer.from(data).toString("base64url");
    const header = base64url(JSON.stringify({ alg: "HS256", typ: "JWT" }));
    const forged = (payload: string, signature?: string) => {
      const digest = createHmac("sha256", "s3cret")
        .update(`${header}.${payload}`)
        .digest("base64url");

      return `${header}.${payload}.${signature ?? digest}`;
    };

    assert.equal(await verifyToken(forged("a"), "s3cret", "peer"), false);
    assert.equal(
      await verifyToken(forged(base64url("not-json")), "s3cret", "peer"),
      false,
    );
    assert.equal(
      await verifyToken(forged(base64url("123")), "s3cret", "peer"),
      false,
    );
    assert.equal(
      await verifyToken(
        forged(
          base64url(JSON.stringify({ from: "peer", iat: 1, exp: 2 })),
          "!!!!",
        ),
        "s3cret",
        "peer",
      ),
      false,
    );
  });

  test("enforces expiry within the clock skew", async () => {
    const token = await signToken("s3cret", "peer");
    const now = Date.now;
    const at = (offset: number) => {
      Date.now = () => now() + offset;
    };

    try {
      at(120 * 1000);
      assert.equal(await verifyToken(token, "s3cret", "peer"), false);

      at(63 * 1000);
      assert.equal(await verifyToken(token, "s3cret", "peer"), true);
    } finally {
      Date.now = now;
    }

    const ahead = Math.floor(Date.now() / 1000) + 30;

    assert.equal(
      await verifyToken(
        sign("s3cret", { from: "peer", iat: ahead, exp: ahead + 60 }),
        "s3cret",
        "peer",
      ),
      true,
    );

    const far = Math.floor(Date.now() / 1000) + 600;

    assert.equal(
      await verifyToken(
        sign("s3cret", { from: "peer", iat: far, exp: far + 60 }),
        "s3cret",
        "peer",
      ),
      false,
    );
  });

  test("works without webcrypto", async () => {
    const original = Object.getOwnPropertyDescriptor(globalThis, "crypto");

    Object.defineProperty(globalThis, "crypto", {
      value: undefined,
      configurable: true,
      writable: true,
    });

    try {
      const token = await signToken("s3cret", "peer");

      assert.equal(await verifyToken(token, "s3cret", "peer"), true);
    } finally {
      if (original !== undefined) {
        Object.defineProperty(globalThis, "crypto", original);
      }
    }
  });

  test("verifies a token signed by an independent hmac", async () => {
    const base64url = (data: string) => Buffer.from(data).toString("base64url");
    const header = base64url(JSON.stringify({ alg: "HS256", typ: "JWT" }));
    const iat = Math.floor(Date.now() / 1000);
    const payload = base64url(
      JSON.stringify({ from: "peer", iat, exp: iat + 60 }),
    );
    const signature = createHmac("sha256", "s3cret")
      .update(`${header}.${payload}`)
      .digest("base64url");

    assert.equal(
      await verifyToken(`${header}.${payload}.${signature}`, "s3cret", "peer"),
      true,
    );
  });
});
