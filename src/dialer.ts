/*
 * dialer.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { parseUrlObject } from "./address.ts";
import type { Client } from "./client.ts";

export type DialerOptions = {
  seeds: Array<string | URL>;
  create: (addr: string, id?: string) => Promise<Client>;
  track: (client: Client, addr: string) => void;
  untrack: (client: Client) => void;
  isClosed: () => boolean;
};

type Seed = {
  key: string;
  label: string;
};

function readSeed(seed: string | URL): Seed {
  const url = parseUrlObject(seed);
  const key = String(seed);

  if (url.username === "" && url.password === "") {
    return { key, label: key };
  }

  return { key, label: `${url.protocol}//${url.host}${url.pathname}` };
}

export class Dialer {
  private readonly seeds: Seed[];
  private readonly dials = new Map<string, { client?: Client }>();
  private readonly create: DialerOptions["create"];
  private readonly track: DialerOptions["track"];
  private readonly untrack: DialerOptions["untrack"];
  private readonly isClosed: DialerOptions["isClosed"];

  constructor(options: DialerOptions) {
    this.seeds = options.seeds.map(readSeed);
    this.create = options.create;
    this.track = options.track;
    this.untrack = options.untrack;
    this.isClosed = options.isClosed;
  }

  add(seed: string | URL) {
    const parsed = readSeed(seed);

    if (!this.seeds.some((existing) => existing.key === parsed.key)) {
      this.seeds.push(parsed);
    }

    void this.dial(parsed.key);
  }

  remove(seed: string | URL) {
    const target = String(seed);
    const index = this.seeds.findIndex((existing) => existing.key === target);

    if (index >= 0) {
      this.seeds.splice(index, 1);
      this.drop(target);
    }
  }

  list() {
    return this.seeds.map((seed) => seed.label);
  }

  has(addr: string) {
    return this.dials.has(addr);
  }

  discover() {
    for (const seed of this.seeds) {
      void this.dial(seed.key);
    }
  }

  drop(addr: string) {
    const dial = this.dials.get(addr);

    this.dials.delete(addr);

    if (dial?.client === undefined) {
      return;
    }

    this.untrack(dial.client);
    dial.client.close();
  }

  close() {
    for (const addr of [...this.dials.keys()]) {
      this.drop(addr);
    }
  }

  async dial(addr: string, id?: string) {
    if (this.dials.has(addr)) {
      return;
    }

    const dial: { client?: Client } = {};

    this.dials.set(addr, dial);

    let client: Client;

    try {
      client = await this.create(addr, id);
    } catch {
      if (this.dials.get(addr) === dial) {
        this.dials.delete(addr);
      }

      return;
    }

    if (this.isClosed() || this.dials.get(addr) !== dial) {
      client.close();
      return;
    }

    dial.client = client;

    this.track(client, addr);

    try {
      await client.connect();
    } catch {
      // the client retries on its own
    }
  }
}
