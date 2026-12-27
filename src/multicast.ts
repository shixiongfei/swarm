/*
 * multicast.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { createSocket } from "node:dgram";
import { isIP } from "node:net";
import { eventlite } from "eventlite.js";
import { rethrowAsync } from "./events.ts";
import { SwarmError } from "./errors.ts";
import { sign, verify } from "./jwt.ts";
import { isLoopback, parseUrl } from "./address.ts";
import { isPassiveMode } from "./envelope.ts";
import type { RemoteInfo, Socket } from "node:dgram";
import type { PeerEntry } from "./envelope.ts";
import type { Epoch } from "./epoch.ts";

type PeerSource = () => PeerEntry[];

export type MulticastOptions = {
  family?: 4 | 6;
  group?: string;
  port?: number;
  interval?: number;
  interface?: string;
  ttl?: number;
};

export function assertMulticastOptions(options?: MulticastOptions) {
  const family = options?.family ?? 4;

  if (family !== 4 && family !== 6) {
    throw new SwarmError(
      "rejected",
      "REJECTED",
      "multicast.family must be 4 or 6",
    );
  }

  const group = options?.group;
  const port = options?.port;
  const ttl = options?.ttl;
  const iface = options?.interface;

  if (group !== undefined) {
    const version = isIP(group);

    if (version !== family || !isMulticastGroup(group, version)) {
      throw new SwarmError(
        "rejected",
        "REJECTED",
        `multicast.group must be an IPv${family} multicast address`,
      );
    }
  }

  if (port !== undefined && (!Number.isInteger(port) || port < 1 || port > 65535)) {
    throw new SwarmError(
      "rejected",
      "REJECTED",
      "multicast.port must be an integer between 1 and 65535",
    );
  }

  if (ttl !== undefined && (!Number.isInteger(ttl) || ttl < 0 || ttl > 255)) {
    throw new SwarmError(
      "rejected",
      "REJECTED",
      "multicast.ttl must be an integer between 0 and 255",
    );
  }

  if (iface !== undefined && isIP(iface) !== family) {
    throw new SwarmError(
      "rejected",
      "REJECTED",
      `multicast.interface must be an IPv${family} address`,
    );
  }
}

function isMulticastGroup(group: string, version: number) {
  if (version === 4) {
    const first = Number(group.split(".", 1)[0]);
    return first >= 224 && first <= 239;
  }

  if (version === 6) {
    const head = parseInt(group.split(":", 1)[0], 16);
    return head >= 0xff00 && head <= 0xffff;
  }

  return false;
}

export type MulticastConfig = MulticastOptions & {
  cluster: string;
  nodeId: string;
  secret: string;
  epoch: Epoch;
  onError?: (error: unknown) => void;
};

export type MulticastEvents = {
  peers: (entries: PeerEntry[]) => void;
};

const defaultGroup = "239.83.104.105";
const defaultGroup6 = "ff02:53:68:69:58:46::";
const defaultPort = 8870;
const defaultInterval = 10000;

export class Multicast {
  readonly events = eventlite<MulticastEvents>({
    isolate: { onError: (error) => this.onError(error) },
  });

  private readonly cluster: string;
  private readonly nodeId: string;
  private readonly secret: string;
  private readonly onError: (error: unknown) => void;
  private readonly family: 4 | 6;
  private readonly group: string;
  private readonly port: number;
  private readonly interval: number;
  private readonly iface: string | undefined;
  private readonly ttl: number;
  private local: PeerSource = () => [];
  private socket: Socket | undefined;
  private timer: ReturnType<typeof setInterval> | undefined;
  private retry: ReturnType<typeof setTimeout> | undefined;
  private settleOpen: (() => void) | undefined;
  private readonly epoch: Epoch;

  constructor(config: MulticastConfig) {
    this.cluster = config.cluster;
    this.nodeId = config.nodeId;
    this.secret = config.secret;
    this.family = config.family ?? 4;

    const groupForFamily = this.family === 6 ? defaultGroup6 : defaultGroup;

    this.group = config.group ?? groupForFamily;
    this.port = config.port ?? defaultPort;
    this.interval = config.interval ?? defaultInterval;
    this.iface = config.interface;
    this.ttl = config.ttl ?? 1;
    this.onError = config.onError ?? rethrowAsync;
    this.epoch = config.epoch;

    this.epoch.signal.addEventListener("abort", () => this.teardown(), {
      once: true,
    });
  }

  get active() {
    return this.socket !== undefined;
  }

  async open(local: PeerSource) {
    this.local = local;

    if (!this.epoch.live) {
      return;
    }

    const socket = createSocket({
      type: this.family === 6 ? "udp6" : "udp4",
      reuseAddr: true,
    });

    this.socket = socket;

    await new Promise<void>((resolve, reject) => {
      const finish = (error?: unknown) => {
        this.settleOpen = undefined;

        if (error === undefined) {
          resolve();
        } else {
          reject(error);
        }
      };

      this.settleOpen = () => finish();

      const onError = (err: Error) => {
        this.dropSocket();
        finish(err);
      };

      socket.once("error", onError);
      socket.bind(this.port, () => {
        socket.removeListener("error", onError);

        try {
          socket.setMulticastTTL(this.ttl);

          if (this.iface !== undefined) {
            socket.setMulticastInterface(this.iface);
          }

          socket.addMembership(this.group, this.iface);
        } catch (err) {
          this.dropSocket();
          finish(err);
          return;
        }

        if (!this.epoch.live) {
          this.dropSocket();
          finish();
          return;
        }

        socket.on("error", () => this.recover(socket));
        socket.on("message", (data, rinfo) => this.receive(data, rinfo));

        this.announce();

        this.timer = setInterval(() => this.announce(), this.interval);

        finish();
      });
    });
  }

  send(entries: PeerEntry[]) {
    if (!this.epoch.live || this.socket === undefined) {
      return;
    }

    for (const entry of entries) {
      const claims = {
        cluster: this.cluster,
        from: entry.id,
        addr: entry.addr,
        startup: entry.startup,
        passive: entry.passive,
      };

      this.socket.send(
        JSON.stringify({
          t: "advertise",
          cluster: claims.cluster,
          from: claims.from,
          addr: claims.addr,
          startup: claims.startup,
          passive: claims.passive,
          sig: sign(this.secret, claims),
        }),
        this.port,
        this.group,
      );
    }
  }

  close() {
    this.epoch.abort();
  }

  private teardown() {
    if (this.retry !== undefined) {
      clearTimeout(this.retry);
      this.retry = undefined;
    }

    this.dropSocket();

    const settleOpen = this.settleOpen;

    this.settleOpen = undefined;

    settleOpen?.();
  }

  private recover(socket: Socket) {
    if (!this.epoch.live || this.socket !== socket) {
      return;
    }

    this.dropSocket();
    this.retryLater();
  }

  private retryLater() {
    if (!this.epoch.live || this.retry !== undefined) {
      return;
    }

    const timer = setTimeout(() => {
      this.retry = undefined;

      if (!this.epoch.live) {
        return;
      }

      void this.open(this.local).catch(() => this.retryLater());
    }, this.interval);

    this.retry = timer;
  }

  private dropSocket() {
    if (this.timer !== undefined) {
      clearInterval(this.timer);
      this.timer = undefined;
    }

    const socket = this.socket;

    if (socket === undefined) {
      return;
    }

    this.socket = undefined;

    socket.removeAllListeners("message");
    socket.removeAllListeners("error");

    try {
      socket.close();
    } catch {
      // the socket may not have been bound
    }
  }

  announce() {
    this.send(this.local());
  }

  private receive(data: Buffer, rinfo: RemoteInfo) {
    let message: unknown;

    try {
      message = JSON.parse(data.toString());
    } catch {
      return;
    }

    const value = message as {
      t?: unknown;
      cluster?: unknown;
      from?: unknown;
      addr?: unknown;
      startup?: unknown;
      passive?: unknown;
      sig?: unknown;
    };

    if (
      value.t !== "advertise" ||
      typeof value.cluster !== "string" ||
      typeof value.from !== "string" ||
      typeof value.addr !== "string" ||
      !Number.isInteger(value.startup) ||
      (value.passive !== undefined && !isPassiveMode(value.passive)) ||
      typeof value.sig !== "string" ||
      value.from === this.nodeId ||
      value.cluster !== this.cluster
    ) {
      return;
    }

    const claims = verify(this.secret, value.sig);

    if (
      claims === undefined ||
      claims.cluster !== value.cluster ||
      claims.from !== value.from ||
      claims.addr !== value.addr ||
      claims.startup !== value.startup ||
      claims.passive !== value.passive
    ) {
      return;
    }

    let host: string | undefined;

    try {
      host = parseUrl(value.addr).host;
    } catch {
      host = undefined;
    }

    if (
      host === undefined ||
      (!isLoopback(rinfo.address) && isLoopback(host))
    ) {
      return;
    }

    const entry: PeerEntry = {
      id: value.from,
      addr: value.addr,
      startup: value.startup as number,
    };

    if (value.passive !== undefined) {
      entry.passive = value.passive;
    }

    this.events.emit("peers", [entry]);
  }
}
