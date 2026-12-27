/*
 * membership.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { isAdvertisable, isLoopback, parseUrl } from "./address.ts";
import type { PeerEntry } from "./envelope.ts";
import type { Epoch } from "./epoch.ts";

export type NodeMember = PeerEntry;

export type LearnResult = {
  ups: NodeMember[];
  replaced: string[];
};

const maxDeparted = 1024;

type PeerRecord = {
  member: NodeMember;
  seen: number;
  host: string | undefined;
};

export type MembershipOptions = {
  epoch: Epoch;
  id: string;
  memberTtl: number;
  broadcast: (ups: NodeMember[], downs: string[]) => void;
  onUp: (member: NodeMember) => void;
  onDown: (member: NodeMember, reason: "forget" | "expire") => void;
};

export class Membership {
  private readonly peers = new Map<string, PeerRecord>();
  private readonly departed = new Map<string, number>();
  private readonly excluded = new Map<string, number>();
  private readonly id: string;
  private readonly memberTtl: number;
  private readonly broadcast: MembershipOptions["broadcast"];
  private readonly onUp: MembershipOptions["onUp"];
  private readonly onDown: MembershipOptions["onDown"];
  private timer: ReturnType<typeof setTimeout> | undefined;
  private readonly epoch: Epoch;

  constructor(options: MembershipOptions) {
    this.epoch = options.epoch;
    this.id = options.id;
    this.memberTtl = options.memberTtl;
    this.broadcast = options.broadcast;
    this.onUp = options.onUp;
    this.onDown = options.onDown;

    this.epoch.signal.addEventListener("abort", () => this.teardown(), {
      once: true,
    });
  }

  learn(entries: PeerEntry[], local: boolean): LearnResult {
    const now = Date.now();
    const result: LearnResult = { ups: [], replaced: [] };

    for (const entry of entries) {
      if (entry.id === this.id) {
        continue;
      }

      if (
        this.blocked(this.departed, entry.id, now) ||
        this.blocked(this.excluded, entry.id, now)
      ) {
        continue;
      }

      const record = this.peers.get(entry.id);
      const existing = record?.member;
      let host: string;
      let addr: string;

      try {
        const parsed = parseUrl(entry.addr);
        host = parsed.host;
        addr = parsed.address;
      } catch {
        continue;
      }

      if (!isAdvertisable(host) || (!local && isLoopback(host))) {
        continue;
      }

      if (record !== undefined && existing !== undefined) {
        record.seen = now;
        record.host = host;

        if (existing.addr !== addr) {
          result.replaced.push(existing.addr);
          existing.addr = addr;
          existing.startup = entry.startup;
          existing.passive = entry.passive;
          result.ups.push(existing);
        } else if (
          existing.startup !== entry.startup ||
          existing.passive !== entry.passive
        ) {
          existing.startup = entry.startup;
          existing.passive = entry.passive;
          result.ups.push(existing);
        }

        continue;
      }

      const member = { ...entry, addr };

      this.peers.set(entry.id, { member, seen: now, host });
      result.ups.push(member);
      this.onUp(member);
    }

    this.schedule(now);

    if (result.ups.length > 0) {
      this.broadcast(result.ups, []);
    }

    return result;
  }

  linkUp(peer: string) {
    this.departed.delete(peer);
    this.refresh(peer);
  }

  admit(peer: string) {
    this.departed.delete(peer);
    this.excluded.delete(peer);
    this.refresh(peer);
  }

  touch(peer: string | undefined) {
    this.refresh(peer);
  }

  isExcluded(id: string) {
    return this.blocked(this.excluded, id, Date.now());
  }

  upsertSelf(member: NodeMember) {
    const addr = parseUrl(member.addr).address;
    const self =
      member.passive === undefined
        ? { id: member.id, addr, startup: member.startup }
        : { ...member, addr };
    const existing = this.peers.get(self.id);

    this.peers.set(self.id, {
      member: self,
      seen: existing?.seen ?? Date.now(),
      host: undefined,
    });
    this.broadcast([self], []);
  }

  self() {
    const record = this.peers.get(this.id);

    return record === undefined ? [] : [record.member];
  }

  forget(id: string) {
    const record = this.peers.get(id);

    if (record !== undefined) {
      this.peers.delete(id);
      this.broadcast([], [id]);
      this.onDown(record.member, "forget");
    }
  }

  depart(peer: string | undefined) {
    if (peer === undefined || peer === this.id) {
      return;
    }

    this.tombstone(this.departed, peer);

    this.forget(peer);
  }

  leave(id: string) {
    if (id === this.id) {
      return;
    }

    this.tombstone(this.excluded, id);
    this.forget(id);
  }

  private blocked(map: Map<string, number>, id: string, now: number) {
    const until = map.get(id);

    if (until === undefined) {
      return false;
    }

    if (until > now) {
      return true;
    }

    map.delete(id);
    return false;
  }

  private refresh(id: string | undefined) {
    if (id === undefined) {
      return;
    }

    const record = this.peers.get(id);

    if (record !== undefined) {
      record.seen = Date.now();
    }
  }

  private tombstone(map: Map<string, number>, id: string) {
    map.delete(id);
    map.set(id, Date.now() + this.memberTtl);

    if (map.size > maxDeparted) {
      const oldest = map.keys().next().value;

      if (oldest !== undefined) {
        map.delete(oldest);
      }
    }
  }

  linkDown(peer: string | undefined) {
    if (peer !== undefined) {
      const record = this.peers.get(peer);

      if (record !== undefined) {
        record.seen = Date.now();
      }
    }

    this.schedule(Date.now());
  }

  shared(local: boolean) {
    const members = [...this.peers.values()].map((record) => record.member);

    if (local) {
      return members;
    }

    return members.filter((member) => !isLoopback(this.hostOf(member)));
  }

  members() {
    return [...this.peers.values()].map(({ member }) =>
      member.passive === undefined
        ? { id: member.id, addr: member.addr, startup: member.startup }
        : {
            id: member.id,
            addr: member.addr,
            startup: member.startup,
            passive: member.passive,
          },
    );
  }

  close() {
    this.epoch.abort();
  }

  private teardown() {
    if (this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }

    this.peers.clear();
    this.departed.clear();
    this.excluded.clear();
  }

  private hostOf(member: NodeMember) {
    const record = this.peers.get(member.id);

    if (record?.host !== undefined) {
      return record.host;
    }

    const host = parseUrl(member.addr).host;

    if (record !== undefined) {
      record.host = host;
    }

    return host;
  }

  private prune(now: number) {
    const downs: string[] = [];

    for (const record of this.peers.values()) {
      const member = record.member;

      if (member.id === this.id) {
        continue;
      }

      if (record.seen + this.memberTtl > now) {
        continue;
      }

      this.peers.delete(member.id);
      this.onDown(member, "expire");
      downs.push(member.id);
    }

    this.schedule(now);

    if (downs.length > 0) {
      this.broadcast([], downs);
    }
  }

  private schedule(now: number) {
    if (!this.epoch.live) {
      return;
    }

    if (this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }

    let next: number | undefined;

    for (const record of this.peers.values()) {
      const member = record.member;

      if (member.id === this.id) {
        continue;
      }

      const deadline = record.seen + this.memberTtl;

      if (next === undefined || deadline < next) {
        next = deadline;
      }
    }

    if (next === undefined) {
      return;
    }

    this.timer = setTimeout(
      () => {
        this.timer = undefined;

        this.prune(Date.now());
      },
      Math.max(0, next - now),
    );
  }
}
