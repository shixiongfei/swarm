/*
 * nodehub.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { eventlite } from "eventlite.js";
import { SwarmError } from "./errors.ts";
import { rethrowAsync } from "./events.ts";
import { NodeLink } from "./nodelink.ts";
import { Watcher } from "./watcher.ts";
import type { Link } from "./link.ts";
import type { NodeLinkConfig } from "./nodelink.ts";
import type { Provider } from "./provider.ts";
import type { PeerEntry } from "./envelope.ts";
import type { Epoch } from "./epoch.ts";
import type { Observable, WatchHandler } from "./registry.ts";

export type NodeHubEvents = {
  open: (nodeLink: NodeLink) => void;
  peers: (nodeLink: NodeLink, members: PeerEntry[]) => void;
  peersGone: (nodeLink: NodeLink, ids: string[]) => void;
  bye: (nodeLink: NodeLink) => void;
  drop: (error: SwarmError) => void;
};

export type NodeHubConfig = NodeLinkConfig & { epoch: Epoch };

export class NodeHub implements Observable {
  readonly events = eventlite<NodeHubEvents>({
    allowDuplicate: true,
    isolate: { onError: (error) => this.onError(error) },
  });

  private readonly onError: (error: unknown) => void;
  private readonly secret: string;
  private readonly cluster: string;
  private readonly passive: NodeLinkConfig["passive"];
  private readonly provider: Provider;
  private readonly startup: number;
  private readonly heartbeatInterval: number;
  private readonly heartbeatTimeout: number;
  private readonly handshakeTimeout?: number;
  private readonly maxInflight?: number;
  private readonly maxInbound?: number;
  private readonly maxInboundTimeout?: number;
  private readonly nodeLinks: NodeLink[] = [];
  private readonly watcher: Watcher;
  private readonly epoch: Epoch;

  constructor(config: NodeHubConfig) {
    this.epoch = config.epoch;
    this.onError =
      config.onError !== undefined ? config.onError : rethrowAsync;
    this.watcher = new Watcher(
      this.epoch.child(),
      (error) => this.onError(error),
    );
    this.provider = config.provider;
    this.startup = config.startup;
    this.secret = config.secret;
    this.cluster = config.cluster;
    this.passive = config.passive;
    this.heartbeatInterval = config.heartbeatInterval;
    this.heartbeatTimeout = config.heartbeatTimeout;
    this.handshakeTimeout = config.handshakeTimeout;
    this.maxInflight = config.maxInflight;
    this.maxInbound = config.maxInbound;
    this.maxInboundTimeout = config.maxInboundTimeout;
  }

  join(link: Link) {
    const nodeLink = new NodeLink(link, {
      epoch: this.epoch.child(),
      provider: this.provider,
      startup: this.startup,
      secret: this.secret,
      cluster: this.cluster,
      passive: this.passive,
      heartbeatInterval: this.heartbeatInterval,
      heartbeatTimeout: this.heartbeatTimeout,
      handshakeTimeout: this.handshakeTimeout,
      maxInflight: this.maxInflight,
      maxInbound: this.maxInbound,
      maxInboundTimeout: this.maxInboundTimeout,
      onError: this.onError,
    });

    this.nodeLinks.push(nodeLink);
    this.watcher.addSource(nodeLink);

    nodeLink.events.on("open", () => this.events.emit("open", nodeLink));
    nodeLink.events.on("peers", (members) =>
      this.events.emit("peers", nodeLink, members),
    );
    nodeLink.events.on("peersGone", (ids) =>
      this.events.emit("peersGone", nodeLink, ids),
    );
    nodeLink.events.on("bye", () => this.events.emit("bye", nodeLink));
    nodeLink.events.on("drop", (error) => this.events.emit("drop", error));
    nodeLink.events.on("close", () => this.detach(nodeLink));
  }

  get links(): readonly NodeLink[] {
    return this.nodeLinks;
  }

  watch(handler: WatchHandler): () => void;
  watch(service: string, handler: WatchHandler): () => void;
  watch(service: string | WatchHandler, handler?: WatchHandler) {
    if (typeof service === "function") {
      return this.watcher.watch(service);
    }

    if (handler === undefined) {
      throw new SwarmError("rejected", "REJECTED", "watch handler is required");
    }

    return this.watcher.watch(service, handler);
  }

  close() {
    this.epoch.abort();

    const links = [...this.nodeLinks];

    this.nodeLinks.length = 0;
    this.watcher.close();

    for (const link of links) {
      link.close();
    }
  }

  private detach(link: NodeLink) {
    const index = this.nodeLinks.indexOf(link);

    if (index < 0) {
      return;
    }

    this.nodeLinks.splice(index, 1);
    this.watcher.removeSource(link);
  }
}
