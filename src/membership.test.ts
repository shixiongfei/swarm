/*
 * membership.test.ts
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
import { Membership } from "./membership.ts";
import { createEpoch } from "./epoch.ts";
import type { MembershipOptions } from "./membership.ts";
import type { NodeMember } from "./membership.ts";
import type { PeerEntry } from "./envelope.ts";

function makeMembership(overrides: Partial<MembershipOptions> = {}) {
  const up: NodeMember[] = [];
  const down: NodeMember[] = [];
  const reasons: Array<"forget" | "expire"> = [];
  const replaced: string[] = [];
  let broadcasts = 0;

  const membership = new Membership({
    epoch: createEpoch(),
    id: "self",
    memberTtl: 60000,
    broadcast: () => {
      broadcasts += 1;
    },
    onUp: (member) => up.push(member),
    onDown: (member, reason) => {
      down.push(member);
      reasons.push(reason);
    },
    ...overrides,
  });

  const learn = (entries: PeerEntry[], local: boolean) => {
    const result = membership.learn(entries, local);
    replaced.push(...result.replaced);
    return result;
  };

  return {
    membership,
    up,
    down,
    reasons,
    replaced,
    broadcasts: () => broadcasts,
    learn,
  };
}

const remote = { id: "peer", addr: "tcp://10.0.0.9:9", startup: 1 };

describe("Membership", () => {
  test("learn skips its own id and loopback hosts from a remote link", (t) => {
    const { membership } = makeMembership();

    t.after(() => membership.close());

    membership.upsertSelf({
      id: "self",
      addr: "tcp://127.0.0.1:9",
      startup: 1,
    });

    membership.learn(
      [
        { id: "self", addr: "tcp://10.0.0.9:9", startup: 1 },
        { id: "local", addr: "tcp://127.0.0.1:9", startup: 1 },
      ],
      false,
    );

    assert.deepEqual(membership.members().map((member) => member.id), ["self"]);

    membership.learn([remote], false);

    assert.deepEqual(membership.members().map((member) => member.id), ["self", "peer"]);
  });

  test("learn announces a new member and broadcasts it", (t) => {
    const { membership, up, broadcasts, learn } = makeMembership();

    t.after(() => membership.close());

    const leaf = { ...remote, passive: "leaf" } as const;

    learn([leaf], false);

    assert.deepEqual(membership.members(), [leaf]);
    assert.deepEqual(up, [leaf]);
    assert.equal(broadcasts(), 1);
  });

  test("learn updates a relocated member and reports its old address", (t) => {
    const { membership, replaced, broadcasts, learn } = makeMembership();

    t.after(() => membership.close());

    const first = "tcp://10.0.0.9:9";
    const second = "tcp://10.0.0.9:10";

    learn([{ id: remote.id, addr: first, startup: 1 }], true);
    learn([{ id: remote.id, addr: second, startup: 2 }], true);

    assert.deepEqual(membership.members(), [
      { id: remote.id, addr: second, startup: 2 },
    ]);
    assert.deepEqual(replaced, [first]);
    assert.equal(broadcasts(), 2);
  });

  test("learn refreshes the startup of a member that restarted in place", (t) => {
    const { membership, broadcasts } = makeMembership();

    t.after(() => membership.close());

    membership.learn([{ id: remote.id, addr: remote.addr, startup: 1 }], true);
    membership.learn([{ id: remote.id, addr: remote.addr, startup: 2 }], true);

    assert.deepEqual(membership.members(), [
      { id: remote.id, addr: remote.addr, startup: 2 },
    ]);
    assert.equal(broadcasts(), 2);
  });

  test("expires a member after the eviction window", (t) => {
    t.mock.timers.enable({ apis: ["setTimeout", "Date"] });

    const { membership, down, reasons, learn } = makeMembership({ memberTtl: 30 });

    t.after(() => membership.close());

    learn([remote], true);

    t.mock.timers.tick(31);

    assert.deepEqual(membership.members(), []);
    assert.deepEqual(down, [remote]);
    assert.deepEqual(reasons, ["expire"]);

    membership.linkUp(remote.id);
    learn([remote], true);

    assert.deepEqual(membership.members(), [remote]);

    t.mock.timers.tick(20);
    membership.touch(remote.id);
    t.mock.timers.tick(10);

    assert.deepEqual(membership.members(), [remote]);

    t.mock.timers.tick(20);

    assert.deepEqual(membership.members(), []);

    membership.leave(remote.id);
    assert.deepEqual(learn([remote], true).ups, []);

    t.mock.timers.tick(29);
    assert.deepEqual(learn([remote], true).ups, []);

    t.mock.timers.tick(1);
    assert.deepEqual(learn([remote], true).ups, [remote]);
    assert.deepEqual(membership.members(), [remote]);
  });

  test("refreshes freshness when the link closes", (t) => {
    t.mock.timers.enable({ apis: ["setTimeout", "Date"] });

    const { membership } = makeMembership({ memberTtl: 120 });

    t.after(() => membership.close());

    membership.learn([remote], true);

    t.mock.timers.tick(90);

    membership.linkDown(remote.id);

    t.mock.timers.tick(90);

    assert.deepEqual(membership.members(), [remote]);

    t.mock.timers.tick(60);

    assert.deepEqual(membership.members(), []);
  });

  test("depart forgets the member and suppresses gossip", (t) => {
    const { membership, down, reasons } = makeMembership();

    t.after(() => membership.close());

    membership.learn([remote], true);
    membership.depart(remote.id);

    assert.deepEqual(membership.members(), []);
    assert.deepEqual(down, [remote]);
    assert.deepEqual(reasons, ["forget"]);
  });

  test("leave forgets a known member and ignores an unknown one", (t) => {
    const { membership, down, reasons } = makeMembership();

    t.after(() => membership.close());

    membership.learn([remote], true);
    membership.leave("missing");
    membership.leave(remote.id);

    assert.deepEqual(membership.members(), []);
    assert.deepEqual(down, [remote]);
    assert.deepEqual(reasons, ["forget"]);
  });

  test("leave and bye suppress repeat gossip until admitted, a mismatch forget does not", (t) => {
    for (const remove of ["leave", "bye", "mismatch"] as const) {
      const { membership, learn } = makeMembership();

      t.after(() => membership.close());

      learn([remote], true);

      if (remove === "leave") {
        membership.leave(remote.id);
      } else if (remove === "bye") {
        membership.depart(remote.id);
      } else {
        membership.forget(remote.id);
      }

      const ups = learn([remote], true).ups;

      if (remove === "mismatch") {
        assert.deepEqual(membership.members(), [remote], remove);
        assert.deepEqual(ups, [remote], remove);
        continue;
      }

      assert.deepEqual(membership.members(), [], remove);
      assert.deepEqual(ups, [], remove);

      membership.linkUp(remote.id);

      if (remove === "leave") {
        assert.deepEqual(learn([remote], true).ups, [], remove);
        assert.deepEqual(membership.members(), [], remove);

        membership.admit(remote.id);
      }

      learn([remote], true);

      assert.deepEqual(membership.members(), [remote], remove);
    }
  });

  test("leave keeps a bounded history of departed members", (t) => {
    const { membership } = makeMembership();

    t.after(() => membership.close());

    membership.leave(remote.id);

    for (let i = 0; i < 2000; i++) {
      membership.leave(`gone-${i}`);
    }

    membership.leave(remote.id);

    const evicted = { id: "gone-0", addr: "tcp://10.0.0.8:8", startup: 1 };

    membership.learn([remote, evicted], true);

    assert.deepEqual(
      membership.members().map((member) => member.id),
      [evicted.id],
    );
  });

  test("upsertSelf replaces the member in place and keeps one entry", (t) => {
    const { membership, broadcasts } = makeMembership();

    t.after(() => membership.close());

    const self = { id: "self", addr: "tcp://10.0.0.1:1", startup: 1 };

    membership.upsertSelf(self);
    membership.upsertSelf({ id: "self", addr: "tcp://10.0.0.1:2", startup: 1 });

    assert.deepEqual(membership.self(), [
      { id: "self", addr: "tcp://10.0.0.1:2", startup: 1 },
    ]);
    assert.equal(broadcasts(), 2);
  });

  test("upsertSelf hides itself once it moves to a loopback address", (t) => {
    const { membership } = makeMembership();

    t.after(() => membership.close());

    const first = { id: "self", addr: "tcp://10.0.0.1:1", startup: 1 };

    membership.upsertSelf(first);

    assert.deepEqual(membership.shared(false), [first]);

    membership.upsertSelf({ id: "self", addr: "tcp://127.0.0.1:1", startup: 1 });

    assert.deepEqual(membership.shared(false), []);
  });

  test("shared hides loopback members from a remote link", (t) => {
    const { membership } = makeMembership();

    t.after(() => membership.close());

    const local = { id: "local", addr: "tcp://127.0.0.1:9", startup: 1 };

    membership.learn([local, remote], true);

    assert.deepEqual(membership.shared(true), [local, remote]);
    assert.deepEqual(membership.shared(false), [remote]);
  });

  test("shared follows a member that relocates to a loopback address", (t) => {
    const { membership } = makeMembership();

    t.after(() => membership.close());

    membership.learn([{ ...remote }], true);
    membership.learn(
      [{ id: remote.id, addr: "tcp://127.0.0.1:9", startup: 2 }],
      true,
    );

    assert.deepEqual(membership.shared(false), []);
  });

  test("learn keeps the member host when it rejects a loopback relocation", (t) => {
    const { membership } = makeMembership();

    t.after(() => membership.close());

    membership.learn([{ ...remote }], true);
    membership.learn(
      [{ id: remote.id, addr: "tcp://127.0.0.1:9", startup: 2 }],
      false,
    );

    assert.deepEqual(membership.shared(false), [{ ...remote }]);
  });

  test("close clears the member table and stops the prune timer", (t) => {
    t.mock.timers.enable({ apis: ["setTimeout", "Date"] });

    const { membership, down } = makeMembership({ memberTtl: 20 });

    t.after(() => membership.close());

    membership.learn([remote], true);
    membership.close();

    t.mock.timers.tick(60);

    assert.deepEqual(membership.members(), []);
    assert.deepEqual(down, []);
  });

  test("a parent abort clears the member table", (t) => {
    const root = createEpoch();
    const { membership } = makeMembership({ epoch: root.child() });

    t.after(() => root.abort());

    membership.learn([remote], true);
    root.abort();

    assert.deepEqual(membership.members(), []);
  });

  test("learn skips entries whose address cannot be parsed", (t) => {
    const { membership, learn } = makeMembership();

    t.after(() => membership.close());

    const { ups } = learn(
      [{ id: "bad", addr: "not a url", startup: 1 }, remote],
      true,
    );

    assert.deepEqual(membership.members(), [remote]);
    assert.deepEqual(ups, [remote]);
  });

  test("learn does not announce an unchanged member", (t) => {
    const { membership, up, broadcasts } = makeMembership();

    t.after(() => membership.close());

    membership.learn([remote], true);
    membership.learn([remote], true);

    assert.deepEqual(up, [remote]);
    assert.equal(broadcasts(), 1);
  });

});
