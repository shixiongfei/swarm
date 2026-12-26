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
import type { PassiveMode, PeerEntry } from "./envelope.ts";
import type { Epoch } from "./epoch.ts";

export type NodeMember = PeerEntry;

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
  dialTtl: number;
  linked: () => Set<string>;
  dialing: (addr: string) => boolean;
  dial: (addr: string, id: string) => void;
  drop: (addr: string) => void;
  broadcast: (ups: NodeMember[], downs: string[]) => void;
  onUp: (member: NodeMember) => void;
  onDown: (member: NodeMember) => void;
};

export class Membership {
  private readonly peers = new Map<string, PeerRecord>();
  private readonly expiries = new Map<string, number>();
  private readonly departed = new Map<string, number>();
  private readonly id: string;
  private readonly memberTtl: number;
  private readonly dialTtl: number;
  private readonly linked: MembershipOptions["linked"];
  private readonly dialing: MembershipOptions["dialing"];
  private readonly dial: MembershipOptions["dial"];
  private readonly drop: MembershipOptions["drop"];
  private readonly broadcast: MembershipOptions["broadcast"];
  private readonly onUp: MembershipOptions["onUp"];
  private readonly onDown: MembershipOptions["onDown"];
  private timer: ReturnType<typeof setTimeout> | undefined;
  private readonly epoch: Epoch;

  constructor(options: MembershipOptions) {
    this.epoch = options.epoch;
    this.id = options.id;
    this.memberTtl = options.memberTtl;
    this.dialTtl = options.dialTtl;
    this.linked = options.linked;
    this.dialing = options.dialing;
    this.dial = options.dial;
    this.drop = options.drop;
    this.broadcast = options.broadcast;
    this.onUp = options.onUp;
    this.onDown = options.onDown;

    this.epoch.signal.addEventListener("abort", () => this.teardown(), {
      once: true,
    });
  }

  learn(entries: PeerEntry[], local: boolean) {
    const now = Date.now();
    const advertised = this.peers.has(this.id);
    const linked = this.linked();
    const ups: NodeMember[] = [];

    for (const entry of entries) {
      if (entry.id === this.id) {
        continue;
      }

      const gone = this.departed.get(entry.id);

      if (gone !== undefined) {
        if (gone > now) {
          continue;
        }

        this.departed.delete(entry.id);
      }

      const record = this.peers.get(entry.id);
      const existing = record?.member;
      let host: string;

      try {
        host =
          existing !== undefined && existing.addr === entry.addr
            ? this.hostOf(existing)
            : parseUrl(entry.addr).host;
      } catch {
        continue;
      }

      if (!isAdvertisable(host) || (!local && isLoopback(host))) {
        continue;
      }

      this.expiries.delete(entry.addr);

      if (record !== undefined && existing !== undefined) {
        record.seen = now;
        record.host = host;

        if (existing.addr !== entry.addr) {
          if (this.dialing(existing.addr)) {
            this.expiries.set(existing.addr, now + this.dialTtl);
          }

          existing.addr = entry.addr;
          existing.startup = entry.startup;
          existing.passive = entry.passive;
          ups.push(existing);

          if (!linked.has(entry.id) && !this.dialing(entry.addr)) {
            this.dial(entry.addr, entry.id);
          }
        } else if (
          existing.startup !== entry.startup ||
          existing.passive !== entry.passive
        ) {
          existing.startup = entry.startup;
          existing.passive = entry.passive;
          ups.push(existing);
        }

        continue;
      }

      this.peers.set(entry.id, { member: entry, seen: now, host });
      ups.push(entry);
      this.onUp(entry);

      if (
        (entry.passive !== undefined || !advertised || this.id < entry.id) &&
        !linked.has(entry.id)
      ) {
        this.dial(entry.addr, entry.id);
      }
    }

    this.schedule(now);

    if (ups.length > 0) {
      this.broadcast(ups, []);
    }
  }

  attach(
    peer?: string,
    addr?: string,
    startup?: number,
    passive?: PassiveMode,
  ): NodeMember | undefined {
    if (addr !== undefined) {
      this.expiries.delete(addr);
    }

    if (peer === undefined || addr === undefined || startup === undefined) {
      return undefined;
    }

    const now = Date.now();
    const existing = this.peers.get(peer);

    this.departed.delete(peer);

    if (existing !== undefined) {
      existing.seen = now;
      return undefined;
    }

    const member =
      passive === undefined
        ? { id: peer, addr, startup }
        : { id: peer, addr, startup, passive };

    this.peers.set(peer, { member, seen: now, host: undefined });
    this.broadcast([member], []);

    return member;
  }

  upsertSelf(member: NodeMember) {
    const self =
      member.passive === undefined
        ? { id: member.id, addr: member.addr, startup: member.startup }
        : member;
    const existing = this.peers.get(self.id);

    this.peers.set(self.id, {
      member: self,
      seen: existing?.seen ?? Date.now(),
      host: undefined,
    });
    this.broadcast([self], []);
  }

  has(id: string) {
    return this.peers.has(id);
  }

  self() {
    const record = this.peers.get(this.id);

    return record === undefined ? [] : [record.member];
  }

  forget(id: string, addr: string) {
    const record = this.peers.get(id);

    if (record !== undefined) {
      this.peers.delete(id);
      this.broadcast([], [id]);
      this.onDown(record.member);
    }

    this.expiries.delete(addr);
    this.drop(addr);
  }

  forgetByLink(peer: string | undefined) {
    if (peer === undefined) {
      return;
    }

    this.tombstone(peer);

    const record = this.peers.get(peer);

    if (record !== undefined) {
      this.forget(record.member.id, record.member.addr);
    }
  }

  leave(id: string) {
    if (id === this.id) {
      return;
    }

    this.tombstone(id);

    const record = this.peers.get(id);

    if (record !== undefined) {
      this.forget(record.member.id, record.member.addr);
    }
  }

  private tombstone(id: string) {
    this.departed.delete(id);
    this.departed.set(id, Date.now() + this.memberTtl);

    if (this.departed.size > maxDeparted) {
      const oldest = this.departed.keys().next().value;

      if (oldest !== undefined) {
        this.departed.delete(oldest);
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
    this.expiries.clear();
    this.departed.clear();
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
    const linked = this.linked();
    const downs: string[] = [];

    for (const record of this.peers.values()) {
      const member = record.member;

      if (member.id === this.id || linked.has(member.id)) {
        continue;
      }

      if (record.seen + this.memberTtl > now) {
        continue;
      }

      this.peers.delete(member.id);
      this.onDown(member);
      downs.push(member.id);

      if (this.dialing(member.addr)) {
        this.expiries.set(member.addr, now + this.dialTtl);
      }
    }

    for (const [addr, expires] of this.expiries) {
      if (expires <= now) {
        this.expiries.delete(addr);
        this.drop(addr);
      }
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

    const linked = this.linked();
    let next: number | undefined;

    for (const record of this.peers.values()) {
      const member = record.member;

      if (member.id === this.id || linked.has(member.id)) {
        continue;
      }

      const deadline = record.seen + this.memberTtl;

      if (next === undefined || deadline < next) {
        next = deadline;
      }
    }

    for (const deadline of this.expiries.values()) {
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
