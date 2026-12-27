/*
 * discovery.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { SwarmError, messageOf } from "./errors.ts";
import { isTimeout } from "./timeout.ts";
import { assertMulticastOptions } from "./multicast.ts";
import type { Socket } from "node:net";
import type { PassiveMode, PeerEntry } from "./envelope.ts";
import type { Multicast, MulticastOptions } from "./multicast.ts";
import type { UnixDiscovery } from "./unixdiscovery.ts";
import type { Epoch } from "./epoch.ts";

export type DiscoveryOptions = {
  dir?: string;
  interval?: number;
};

export type DiscoveryEndpoint = {
  addr: string;
  target: string;
  nodeId: string;
  passive?: PassiveMode;
};

export type DiscoveryHostOptions = {
  epoch: Epoch;
  nodeId: string;
  cluster: string;
  secret: string;
  passive?: PassiveMode;
  multicast?: MulticastOptions;
  discovery?: boolean | DiscoveryOptions;
  learn: (entries: PeerEntry[], local: boolean) => void;
  self: () => PeerEntry[];
  accept: (socket: Socket) => void;
  endpoints: (endpoints: DiscoveryEndpoint[]) => void;
  onError: (error: unknown) => void;
  onReady: (directory: string) => void;
};

export class Discovery {
  private readonly nodeId: string;
  private readonly cluster: string;
  private readonly secret: string;
  private readonly passive: PassiveMode | undefined;
  private readonly multicastConfig: MulticastOptions | undefined;
  private readonly config: DiscoveryOptions | undefined;
  private readonly epoch: Epoch;
  private readonly learn: DiscoveryHostOptions["learn"];
  private readonly self: DiscoveryHostOptions["self"];
  private readonly accept: DiscoveryHostOptions["accept"];
  private readonly endpoints: DiscoveryHostOptions["endpoints"];
  private readonly onError: DiscoveryHostOptions["onError"];
  private readonly onReady: DiscoveryHostOptions["onReady"];
  private multicast: Multicast | undefined;
  private unixDiscovery: UnixDiscovery | undefined;

  constructor(options: DiscoveryHostOptions) {
    this.epoch = options.epoch;
    this.nodeId = options.nodeId;
    this.cluster = options.cluster;
    this.secret = options.secret;
    this.passive = options.passive;
    this.multicastConfig = options.multicast;
    this.config =
      options.discovery === undefined || options.discovery === false
        ? undefined
        : options.discovery === true
          ? {}
          : options.discovery;

    assertMulticastOptions(this.multicastConfig);
    assertInterval("multicast.interval", this.multicastConfig?.interval);
    assertInterval("discovery.interval", this.config?.interval);

    this.learn = options.learn;
    this.self = options.self;
    this.accept = options.accept;
    this.endpoints = options.endpoints;
    this.onError = options.onError;
    this.onReady = options.onReady;
  }

  get multicastActive() {
    return this.multicast !== undefined && this.multicast.active;
  }

  get unixActive() {
    return this.unixDiscovery !== undefined && this.unixDiscovery.active;
  }

  close() {
    this.epoch.abort();
  }

  async startMulticast() {
    if (this.multicast !== undefined || this.multicastConfig === undefined) {
      return;
    }

    const options = this.multicastConfig;

    try {
      const { Multicast } = await import("./multicast.ts");

      if (this.multicast !== undefined || !this.epoch.live) {
        return;
      }

      const multicast = new Multicast({
        epoch: this.epoch.child(),
        cluster: this.cluster,
        nodeId: this.nodeId,
        secret: this.secret,
        family: options.family,
        group: options.group,
        port: options.port,
        interval: options.interval,
        interface: options.interface,
        ttl: options.ttl,
        onError: this.onError,
      });

      multicast.events.on("peers", (entries) => this.learn(entries, true));

      this.multicast = multicast;

      await multicast.open(this.self);
    } catch (err) {
      this.multicast = undefined;

      if (this.epoch.live) {
        this.onError(
          new SwarmError(
            "failed",
            "MULTICAST_UNAVAILABLE",
            `multicast is unavailable: ${messageOf(err)}`,
            false,
          ),
        );
      }
    }
  }

  announce() {
    this.multicast?.announce();
  }

  async startUnix() {
    const options = this.config;

    if (
      this.unixDiscovery !== undefined ||
      options === undefined ||
      !this.epoch.live
    ) {
      return;
    }

    let discovery: UnixDiscovery | undefined;

    try {
      const { UnixDiscovery } = await import("./unixdiscovery.ts");

      if (this.unixDiscovery !== undefined || !this.epoch.live) {
        return;
      }

      discovery = new UnixDiscovery({
        epoch: this.epoch.child(),
        nodeId: this.nodeId,
        cluster: this.cluster,
        secret: this.secret,
        passive: this.passive,
        dir: options.dir,
        interval: options.interval,
        onError: this.onError,
      });

      discovery.events.on("accept", (socket) => {
        this.accept(socket);
      });
      discovery.events.on("endpoints", (endpoints) => {
        this.endpoints(endpoints);
      });
      discovery.events.on("error", (error) => this.onError(error));

      this.unixDiscovery = discovery;

      await discovery.open();

      if (this.unixDiscovery === discovery && this.epoch.live) {
        this.onReady(discovery.dir);
      }
    } catch (err) {
      if (discovery !== undefined) {
        discovery.close();
      }

      if (this.unixDiscovery === discovery) {
        this.unixDiscovery = undefined;
      }

      if (this.epoch.live) {
        this.onError(
          err instanceof Error ? err : new Error("unix discovery failed"),
        );
      }
    }
  }
}

function assertInterval(name: string, interval: number | undefined) {
  if (interval !== undefined && !isTimeout(interval)) {
    throw new SwarmError(
      "rejected",
      "INVALID_TIMEOUT",
      `${name} must be a positive number`,
    );
  }
}
