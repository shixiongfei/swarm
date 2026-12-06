/*
 * node.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { eventlite } from "eventlite.js";
import { randomId } from "./random.ts";
import { SwarmError } from "./errors.ts";
import { reportError, rethrowAsync } from "./events.ts";
import { isAdvertisable, normalizePath, parseUrl } from "./address.ts";
import { NodeLocal } from "./nodelocal.ts";
import { LinkPort } from "./linkport.ts";
import { NodeLink } from "./nodelink.ts";
import { NodeHub } from "./nodehub.ts";
import { Dialer } from "./dialer.ts";
import { Discovery } from "./discovery.ts";
import { Membership } from "./membership.ts";
import { PubSub } from "./pubsub.ts";
import { Router, maxHopsLimit } from "./router.ts";
import { Transport } from "./transport.ts";
import { Watcher } from "./watcher.ts";
import { assertTimeout, isTimeout, withCancel } from "./timeout.ts";
import { isPassiveMode } from "./envelope.ts";
import { isMetaData } from "./registry.ts";
import { assertEncodable, maxEnvelopeSize } from "./codec.ts";
import {
  changesFrame,
  downChange,
  peersGoneFrame,
  peersFrame,
  upChange,
} from "./frame.ts";
import { chunk } from "./chunk.ts";
import type { ErrorCode } from "./errors.ts";
import type { WaitOptions } from "./timeout.ts";
import type { LinkCloseReason } from "./nodelink.ts";
import type { PassiveMode } from "./envelope.ts";
import type { NodeMember } from "./membership.ts";
import type { ListenOptions } from "./transport.ts";
import type { WsClientOptions } from "./wsclient.ts";
import type { Link, LinkTransport } from "./link.ts";
import type { Methods, TopicHandler } from "./local.ts";
import type { Provider } from "./provider.ts";
import type { MulticastOptions } from "./multicast.ts";
import type { DiscoveryOptions } from "./discovery.ts";
import type { Change } from "./envelope.ts";
import type {
  Instance,
  MetaData,
  WatchEvent,
  WatchHandler,
} from "./registry.ts";

export type CallOptions = {
  timeout?: number;
  ttl?: number;
  signal?: AbortSignal;
};

export type NodeConfig = {
  cluster: string;
  secret?: string;
  passive?: false | PassiveMode;
  callTimeout?: number;
  memberTtl?: number;
  dialTtl?: number;
  maxHops?: number;
  heartbeatInterval?: number;
  heartbeatTimeout?: number;
  handshakeTimeout?: number;
  maxInflight?: number;
  maxInbound?: number;
  maxInboundTimeout?: number;
  seeds?: Array<string | URL>;
  multicast?: boolean | MulticastOptions;
  discovery?: boolean | DiscoveryOptions;
};

export type NodeLinkInfo = {
  peerId: string | undefined;
  cluster: string | undefined;
  transport: LinkTransport;
  latency: number | undefined;
  local: boolean;
  services: Instance[];
  pending: number;
  inbound: number;
};

export type NodeHealth = {
  inflight: number;
  relay: number;
  drops: Record<string, number>;
};

export type NodeSnapshot = {
  nodeId: string;
  startup: number;
  cluster: string;
  services: Instance[];
  members: NodeMember[];
  links: NodeLinkInfo[];
  seeds: string[];
  multicast: boolean;
  unix: boolean;
  health: NodeHealth;
};

export type NodeLinkDown = NodeLinkInfo & {
  reason: LinkCloseReason;
  code: ErrorCode;
  message: string;
};

export type NodeEvents = {
  "member-up": (member: NodeMember) => void;
  "member-down": (member: NodeMember) => void;
  "link-up": (link: NodeLinkInfo) => void;
  "link-down": (link: NodeLinkDown) => void;
  discovery: (directory: string) => void;
  error: (error: Error) => void;
  close: () => void;
};

const defaultMaxHops = 8;
const gossipDelay = 50;
const defaultHeartbeatInterval = 15000;
const defaultHeartbeatTimeout = 45000;

function assertHops(ttl: number) {
  if (!Number.isSafeInteger(ttl) || ttl < 1 || ttl > maxHopsLimit) {
    throw new SwarmError(
      "rejected",
      "INVALID_HOPS",
      `ttl must be between 1 and ${maxHopsLimit}`,
      false,
    );
  }
}

function assertCall(service: unknown, method: unknown, args: unknown) {
  if (typeof service !== "string") {
    throw new SwarmError("rejected", "REJECTED", "service must be a string");
  }

  if (typeof method !== "string") {
    throw new SwarmError("rejected", "REJECTED", "method must be a string");
  }

  if (!Array.isArray(args)) {
    throw new SwarmError("rejected", "REJECTED", "args must be an array");
  }
}

export class Node implements Provider {
  readonly nodeId = randomId();
  readonly startup = Date.now();
  readonly passive: false | PassiveMode;
  readonly cluster: string;
  readonly secret: string;
  readonly events = eventlite<NodeEvents>({
    allowDuplicate: true,
    isolate: { onError: rethrowAsync },
  });

  private readonly nodeLocal = new NodeLocal(this.nodeId, (error) =>
    reportError(this.events, error),
  );
  private readonly nodeLinks: NodeLink[] = [];
  private readonly nodeHub: NodeHub;
  private readonly watcher = new Watcher();
  private readonly transport: Transport;
  private readonly membership: Membership;
  private readonly dialer: Dialer;
  private readonly pubsub: PubSub;
  private readonly router: Router;
  private readonly discovery: Discovery;
  private readonly dialed = new Map<NodeLink, string>();
  private readonly adopted = new Set<NodeLink>();
  private readonly relayQueue: Change[] = [];
  private readonly drops = new Map<string, number>();
  private relayScheduled = false;
  private readonly callTimeout: number;
  private readonly maxHops: number;
  private readonly maxInflight: number | undefined;
  private readonly maxInbound: number | undefined;
  private readonly heartbeatInterval: number;
  private readonly heartbeatTimeout: number;
  private readonly handshakeTimeout: number | undefined;
  private readonly maxInboundTimeout: number | undefined;
  private readonly settle = () => {
    this.inflight -= 1;
  };

  private inflight = 0;
  private readonly pendingUps = new Map<string, NodeMember>();
  private readonly pendingDowns = new Set<string>();
  private gossip: ReturnType<typeof setTimeout> | undefined;
  private draining = false;
  private closed = false;

  constructor(config: NodeConfig) {
    this.cluster = config.cluster;
    this.secret = config.secret !== undefined ? config.secret : "";

    const passive = config.passive === undefined ? false : config.passive;

    if (passive !== false && !isPassiveMode(passive)) {
      throw new SwarmError(
        "rejected",
        "REJECTED",
        `unknown passive mode: ${String(passive)}`,
      );
    }

    this.passive = passive;

    this.watcher.addSource(this.nodeLocal);

    this.callTimeout =
      config.callTimeout !== undefined ? config.callTimeout : 5000;

    assertTimeout(this.callTimeout);

    const memberTtl = config.memberTtl !== undefined ? config.memberTtl : 60000;
    const dialTtl =
      config.dialTtl !== undefined ? config.dialTtl : 24 * 60 * 60 * 1000;

    this.maxHops =
      config.maxHops !== undefined ? config.maxHops : defaultMaxHops;
    this.maxInflight = config.maxInflight;
    this.maxInbound = config.maxInbound;

    if (
      !Number.isSafeInteger(this.maxHops) ||
      this.maxHops < 1 ||
      this.maxHops > maxHopsLimit
    ) {
      throw new SwarmError(
        "rejected",
        "INVALID_HOPS",
        `maxHops must be between 1 and ${maxHopsLimit}`,
      );
    }

    if (!Number.isSafeInteger(dialTtl) || dialTtl < 1) {
      throw new SwarmError(
        "rejected",
        "INVALID_TIMEOUT",
        "dialTtl must be a positive integer",
      );
    }

    this.heartbeatInterval =
      config.heartbeatInterval !== undefined
        ? config.heartbeatInterval
        : defaultHeartbeatInterval;

    this.heartbeatTimeout =
      config.heartbeatTimeout !== undefined
        ? config.heartbeatTimeout
        : defaultHeartbeatTimeout;

    if (
      !isTimeout(this.heartbeatInterval) ||
      !isTimeout(this.heartbeatTimeout) ||
      this.heartbeatTimeout <= this.heartbeatInterval
    ) {
      throw new SwarmError(
        "rejected",
        "INVALID_TIMEOUT",
        "heartbeatTimeout must be greater than heartbeatInterval",
      );
    }

    if (
      this.maxInflight !== undefined &&
      (!Number.isSafeInteger(this.maxInflight) || this.maxInflight < 1)
    ) {
      throw new SwarmError(
        "rejected",
        "REJECTED",
        "maxInflight must be a positive integer",
      );
    }

    if (
      this.maxInbound !== undefined &&
      (!Number.isSafeInteger(this.maxInbound) || this.maxInbound < 1)
    ) {
      throw new SwarmError(
        "rejected",
        "REJECTED",
        "maxInbound must be a positive integer",
      );
    }

    if (!Number.isSafeInteger(memberTtl) || memberTtl < 1) {
      throw new SwarmError(
        "rejected",
        "INVALID_TIMEOUT",
        "memberTtl must be a positive integer",
      );
    }

    this.handshakeTimeout = config.handshakeTimeout;
    this.maxInboundTimeout = config.maxInboundTimeout;

    if (this.handshakeTimeout !== undefined) {
      assertTimeout(this.handshakeTimeout);
    }

    if (this.maxInboundTimeout !== undefined) {
      assertTimeout(this.maxInboundTimeout);
    }

    this.transport = new Transport({
      nodeId: this.nodeId,
      join: (nodeLink, secret) => this.nodeHub.join(nodeLink, secret),
      attach: (nodeLink, secret, expected, addr, auto) =>
        this.attachLink(nodeLink, secret, expected, addr, auto),
      onError: (error) => reportError(this.events, error),
    });

    this.dialer = new Dialer({
      seeds: config.seeds !== undefined ? config.seeds : [],
      create: (addr, id) => this.transport.createClient(addr, undefined, id),
      track: (client, addr) => this.transport.track(client, addr),
      untrack: (client) => this.transport.untrack(client),
      isClosed: () => this.closed,
    });

    this.membership = new Membership({
      id: this.nodeId,
      memberTtl,
      dialTtl,
      linked: () => this.linkedPeers(),
      dialing: (addr) => this.dialer.has(addr),
      dial: (addr, id) => {
        if (this.passive !== false) {
          return;
        }

        void this.dialer.dial(addr, id);
      },
      drop: (addr) => this.dialer.drop(addr),
      broadcast: (ups, downs) => this.broadcastPeers(ups, downs),
      onUp: (member) => this.events.emit("member-up", member),
      onDown: (member) => this.events.emit("member-down", member),
    });

    this.pubsub = new PubSub({
      nodeId: this.nodeId,
      maxHops: this.maxHops,
      links: () => [...this.nodeLinks, ...this.nodeHub.links],
      local: (topic, data, origin) =>
        this.nodeLocal.publish(topic, data, origin),
      drop: (error) => this.reportDrop(error),
    });

    this.router = new Router({
      nodeId: this.nodeId,
      local: this.nodeLocal,
      maxHops: this.maxHops,
      callTimeout: this.callTimeout,
      links: () => this.nodeLinks,
      hubLinks: () => this.nodeHub.links,
      instances: (service) => this.watcher.instances(service),
    });

    const multicast =
      config.multicast === true
        ? {}
        : config.multicast === false
          ? undefined
          : config.multicast;

    this.discovery = new Discovery({
      nodeId: this.nodeId,
      cluster: this.cluster,
      secret: this.secret,
      multicast,
      discovery: config.discovery,
      learn: (entries, local) => this.membership.learn(entries, local),
      self: () => this.membership.self(),
      join: (link) => this.nodeHub.join(link, this.secret),
      attach: (link, auto) =>
        this.attachLink(link, this.secret, undefined, undefined, auto),
      onError: (error) => reportError(this.events, error),
      onReady: (directory) => this.events.emit("discovery", directory),
    });

    this.nodeHub = new NodeHub({
      secret: this.secret,
      provider: this,
      startup: this.startup,
      cluster: this.cluster,
      passive: this.passive,
      heartbeatInterval: this.heartbeatInterval,
      heartbeatTimeout: this.heartbeatTimeout,
      handshakeTimeout: this.handshakeTimeout,
      maxInflight: this.maxInflight,
      maxInbound: this.maxInbound,
      maxInboundTimeout: this.maxInboundTimeout,
    });

    this.nodeHub.events.on("open", (nodeLink) => {
      const peer = nodeLink.peerId;

      if (peer !== undefined && this.nodeId > peer) {
        for (const outbound of this.nodeLinks.filter(
          (existing) => existing.peerId === peer,
        )) {
          this.dropDialed(outbound);
        }
      }

      this.events.emit("link-up", this.linkInfo(nodeLink));
      nodeLink.events.once("close", () => {
        this.events.emit("link-down", this.linkDownInfo(nodeLink));
      });
      nodeLink.events.on("down", (instance, direct) => {
        if (direct) {
          this.forget(instance);
        }
      });
      this.notifyPeers(nodeLink);
    });
    this.nodeHub.events.on("peers", (nodeLink, members) =>
      this.receivePeers(members, nodeLink.local),
    );
    this.nodeHub.events.on("peersGone", (nodeLink, ids) =>
      this.receivePeersGone(ids),
    );
    this.nodeHub.events.on("bye", (nodeLink) =>
      this.membership.forgetByLink(nodeLink.peerId),
    );
    this.nodeHub.events.on("drop", (error) => this.reportDrop(error));

    this.watcher.addSource(this.nodeHub);
    this.watcher.watch((event) => this.relay(event));

    if (config.discovery) {
      void this.discovery.startUnix();
    }

    this.dialer.discover();
  }

  get isClosed() {
    return this.closed;
  }

  get isOpen() {
    return !this.closed && !this.draining;
  }

  registrations() {
    return this.watcher.instances();
  }

  has(service: string) {
    return this.nodeLocal.has(service);
  }

  private linkInfo(nodeLink: NodeLink): NodeLinkInfo {
    return {
      peerId: nodeLink.peerId,
      cluster: nodeLink.peerCluster,
      transport: nodeLink.transport,
      latency: nodeLink.latency,
      local: nodeLink.local,
      services: nodeLink.instances(),
      pending: nodeLink.pendingCalls,
      inbound: nodeLink.inboundCalls,
    };
  }

  private linkDownInfo(nodeLink: NodeLink): NodeLinkDown {
    return Object.assign(this.linkInfo(nodeLink), {
      reason: nodeLink.closeReason,
      code: nodeLink.closeCode,
      message: nodeLink.closeMessage,
    });
  }

  snapshot(): NodeSnapshot {
    return {
      nodeId: this.nodeId,
      startup: this.startup,
      cluster: this.cluster,
      services: this.watcher.instances(),
      members: this.membership.snapshot(),
      links: [...this.nodeLinks, ...this.nodeHub.links].map((nodeLink) =>
        this.linkInfo(nodeLink),
      ),
      seeds: this.dialer.list(),
      multicast: this.discovery.multicastActive,
      unix: this.discovery.unixActive,
      health: {
        inflight: this.inflight,
        relay: this.relayQueue.length,
        drops: Object.fromEntries(this.drops),
      },
    };
  }

  register(service: string, methods: Methods, meta?: MetaData) {
    this.checkOpen();

    if (typeof service !== "string") {
      throw new SwarmError("rejected", "REJECTED", "service must be a string");
    }

    if (typeof methods !== "object" || methods === null) {
      throw new SwarmError("rejected", "REJECTED", "methods must be an object");
    }

    let ownedMeta = meta;

    if (meta !== undefined) {
      if (!isMetaData(meta)) {
        throw new SwarmError(
          "rejected",
          "REJECTED",
          "meta is not a plain object",
        );
      }

      try {
        assertEncodable(meta);
        ownedMeta = structuredClone(meta);
      } catch (err) {
        throw new SwarmError(
          "rejected",
          "CLONE_FAILED",
          "meta is not encodable",
          false,
        );
      }
    }

    this.nodeLocal.register(service, methods, ownedMeta);

    return this;
  }

  unregister(service: string, methods?: Methods) {
    this.checkNotClosed();
    this.nodeLocal.unregister(service, methods);

    return this;
  }

  attach(port: MessagePort, secret?: string) {
    this.checkOpen();
    this.attachLink(new LinkPort(port, this.nodeId), secret);

    return this;
  }

  join(port: MessagePort, secret?: string) {
    this.checkOpen();
    this.nodeHub.join(new LinkPort(port, this.nodeId), secret);

    return this;
  }

  async listen(url: string | URL, options: ListenOptions = {}) {
    this.checkOpen();

    const { path } = parseUrl(url);
    const ws = options.ws;
    const listenPath =
      ws !== undefined && ws.path !== undefined ? normalizePath(ws.path) : path;

    const advertised =
      options.advertise !== undefined ? parseUrl(options.advertise) : undefined;

    if (advertised !== undefined && !isAdvertisable(advertised.host)) {
      throw new SwarmError(
        "rejected",
        "REJECTED",
        `invalid advertise host: ${advertised.host}`,
      );
    }

    const server = await this.transport.open(url, options);

    if (!this.isOpen) {
      this.transport.close(server);
      throw new SwarmError(
        "rejected",
        "CLOSED",
        this.closed ? "node is closed" : "node is draining",
        false,
      );
    }

    if (advertised !== undefined) {
      if (advertised.portOmitted || advertised.port === 0) {
        advertised.port = server.port;
      }

      const scheme = advertised.secure ? "wss:" : advertised.protocol;
      const name = advertised.host.includes(":")
        ? `[${advertised.host}]`
        : advertised.host;
      const advertisedPath =
        advertised.path !== "/" ? advertised.path : listenPath;
      const suffix =
        scheme === "tcp:" || advertisedPath === "/" ? "" : advertisedPath;
      const self = {
        id: this.nodeId,
        addr: `${scheme}//${name}:${advertised.port}${suffix}`,
        startup: this.startup,
        passive: this.passive === false ? undefined : this.passive,
      };
      this.membership.upsertSelf(self);
    }

    this.dialer.discover();

    if (this.discovery.multicastEnabled) {
      await this.discovery.startMulticast();
    }

    return { host: server.host, port: server.port };
  }

  async connect(url: string | URL, options?: WsClientOptions) {
    this.checkOpen();

    const nodeLink = await this.transport.connect(url, options);

    if (nodeLink !== undefined) {
      try {
        await nodeLink.ready();
      } catch (err) {
        if (nodeLink.closeReason !== "dedupe") {
          throw err;
        }
      }
    }

    if (!this.isOpen) {
      const reason = this.closed ? "node is closed" : "node is draining";

      nodeLink?.close("close", reason);
      throw new SwarmError("rejected", "CLOSED", reason, false);
    }

    return this;
  }

  addSeed(seed: string | URL) {
    this.checkOpen();
    this.dialer.add(seed);

    return this;
  }

  removeSeed(seed: string | URL) {
    this.checkOpen();
    this.dialer.remove(seed);

    return this;
  }

  call(
    service: string,
    method: string,
    args: unknown[] = [],
    options: CallOptions = {},
  ) {
    const timeout =
      options.timeout === undefined ? this.callTimeout : options.timeout;

    try {
      this.checkOpen();

      if (options.ttl !== undefined) {
        assertHops(options.ttl);
      }

      return withCancel(
        this.invoke(
          service,
          method,
          args,
          timeout,
          options.ttl === undefined ? this.maxHops : options.ttl,
          undefined,
          undefined,
          options.signal,
        ),
        options.signal,
      );
    } catch (err) {
      return Promise.reject(err);
    }
  }

  callTo(
    nodeId: string,
    service: string,
    method: string,
    args: unknown[] = [],
    options: CallOptions = {},
  ) {
    const timeout =
      options.timeout === undefined ? this.callTimeout : options.timeout;

    try {
      this.checkOpen();

      if (options.ttl !== undefined) {
        assertHops(options.ttl);
      }

      return withCancel(
        this.invoke(
          service,
          method,
          args,
          timeout,
          options.ttl === undefined ? this.maxHops : options.ttl,
          undefined,
          nodeId,
          options.signal,
        ),
        options.signal,
      );
    } catch (err) {
      return Promise.reject(err);
    }
  }

  invoke(
    service: string,
    method: string,
    args: unknown[],
    timeout?: number,
    ttl?: number,
    source?: NodeLink,
    target?: string,
    signal?: AbortSignal,
    startedAt?: number,
  ) {
    this.checkOpen();

    assertCall(service, method, args);

    if (timeout !== undefined) {
      assertTimeout(timeout);
    }

    const result = this.router.invoke(
      service,
      method,
      args,
      timeout,
      ttl,
      source,
      target,
      signal,
      startedAt,
    );

    return this.track(result);
  }

  watch(handler: WatchHandler): () => void;
  watch(service: string, handler: WatchHandler): () => void;
  watch(service: string | WatchHandler, handler?: WatchHandler) {
    this.checkOpen();

    return typeof service === "function"
      ? this.watcher.watch(service)
      : this.watcher.watch(service, handler as WatchHandler);
  }

  waitFor(service: string, options: WaitOptions = {}) {
    try {
      this.checkOpen();

      if (options.timeout !== undefined) {
        assertTimeout(options.timeout);
      }
    } catch (err) {
      return Promise.reject(err);
    }

    const { timeout, signal } = options;

    if (signal !== undefined && signal.aborted) {
      return Promise.reject(
        new SwarmError("cancelled", "CANCELLED", "wait was cancelled", false),
      );
    }

    return new Promise<Instance>((resolve, reject) => {
      const unsubscribes: Array<() => void> = [];
      let settled = false;
      let timer: ReturnType<typeof setTimeout> | undefined;

      const dispose = () => {
        if (settled) {
          return false;
        }

        settled = true;

        for (const unsubscribe of unsubscribes) {
          unsubscribe();
        }

        if (timer !== undefined) {
          clearTimeout(timer);
        }

        return true;
      };

      const succeed = (instance: Instance) => {
        if (dispose()) {
          resolve(instance);
        }
      };

      const fail = (error: SwarmError) => {
        if (dispose()) {
          reject(error);
        }
      };

      const track = (unsubscribe: () => void) => {
        if (settled) {
          unsubscribe();
        } else {
          unsubscribes.push(unsubscribe);
        }
      };

      track(
        this.watch(service, (event) => {
          if (event.type === "up") {
            succeed(event.instance);
          }
        }),
      );

      track(
        this.events.on("close", () =>
          fail(new SwarmError("rejected", "CLOSED", "node is closed", false)),
        ),
      );

      if (signal !== undefined) {
        const cancel = () =>
          fail(
            new SwarmError(
              "cancelled",
              "CANCELLED",
              "wait was cancelled",
              false,
            ),
          );

        signal.addEventListener("abort", cancel, { once: true });
        track(() => signal.removeEventListener("abort", cancel));
      }

      if (!settled && timeout !== undefined) {
        timer = setTimeout(
          () =>
            fail(
              new SwarmError(
                "timeout",
                "TIMEOUT",
                `wait timed out: ${service}`,
              ),
            ),
          timeout,
        );
      }
    });
  }

  subscribe(topic: string, handler: TopicHandler) {
    this.checkOpen();
    return this.nodeLocal.subscribe(topic, handler);
  }

  publish(
    topic: string,
    data: unknown,
    origin?: string,
    from?: string,
    id?: string,
    ttl?: number,
  ) {
    this.checkOpen();
    this.pubsub.publish(topic, data, origin, from, id, ttl);
  }

  close(): void;
  close(options: { drain: number }): Promise<void>;
  close(options: { drain?: number } = {}) {
    if (options.drain === undefined) {
      this.shutdown();

      return;
    }

    if (options.drain === 0) {
      this.shutdown();

      return Promise.resolve();
    }

    assertTimeout(options.drain);

    this.draining = true;

    for (const nodeLink of [...this.nodeLinks, ...this.nodeHub.links]) {
      nodeLink.drainInbound();
    }

    return this.idle(options.drain).then(() => this.shutdown());
  }

  private shutdown() {
    if (this.closed) {
      return;
    }

    this.closed = true;

    if (this.gossip !== undefined) {
      clearTimeout(this.gossip);
      this.gossip = undefined;
    }

    this.events.emit("close");
    this.membership.close();
    this.discovery.close();

    const links = [...this.nodeLinks, ...this.nodeHub.links];

    for (const nodeLink of links) {
      nodeLink.bye();
    }

    this.nodeHub.close();

    this.pubsub.close();

    this.nodeLocal.close();
    this.watcher.close();

    for (const nodeLink of links) {
      nodeLink.close();
    }

    this.dialer.close();
    this.transport.dispose();
    this.dialed.clear();
    this.adopted.clear();
  }

  async callAll(
    service: string,
    method: string,
    args: unknown[] = [],
    options: CallOptions = {},
  ) {
    this.checkOpen();

    assertCall(service, method, args);
    assertTimeout(
      options.timeout === undefined ? this.callTimeout : options.timeout,
    );

    if (options.ttl !== undefined) {
      assertHops(options.ttl);
    }

    return this.track(this.router.callAll(service, method, args, options));
  }

  private relay(event: WatchEvent) {
    this.relayQueue.push(
      event.type === "up"
        ? upChange(event.instance)
        : downChange(event.instance),
    );

    if (this.relayScheduled) {
      return;
    }

    this.relayScheduled = true;
    queueMicrotask(() => this.flushRelay());
  }

  private flushRelay() {
    this.relayScheduled = false;

    if (this.closed) {
      this.relayQueue.length = 0;
      return;
    }

    let limit = Infinity;

    this.eachPeerLink((nodeLink) => {
      if (nodeLink.transport !== "port") {
        limit = maxEnvelopeSize;
      }
    });

    const { chunks, dropped } = chunk(this.relayQueue, changesFrame, limit);

    for (const { error } of dropped) {
      this.reportDrop(error);
    }

    for (const batch of chunks) {
      this.eachPeerLink((nodeLink, peerId) => {
        if (nodeLink.peerPassive === "leaf") {
          return;
        }

        const items = batch.items.filter(
          (change) =>
            change.from !== peerId &&
            !nodeLink.has(change.service, change.from),
        );

        if (items.length === 0) {
          return;
        }

        if (items.length === batch.items.length) {
          nodeLink.notify(batch.frame);
          return;
        }

        nodeLink.notify(changesFrame(items));
      });
    }

    this.relayQueue.length = 0;
  }

  private forget(instance: Instance) {
    for (const nodeLink of [...this.nodeLinks, ...this.nodeHub.links]) {
      if (nodeLink.has(instance.service, instance.nodeId)) {
        nodeLink.forget(instance);
      }
    }
  }

  private checkOpen() {
    this.checkNotClosed();

    if (this.draining) {
      throw new SwarmError("rejected", "CLOSED", "node is draining", false);
    }
  }

  private checkNotClosed() {
    if (this.closed) {
      throw new SwarmError("rejected", "CLOSED", "node is closed", false);
    }
  }

  private async idle(timeout: number) {
    const deadline = Date.now() + timeout;

    while (this.inflight > 0) {
      if (Date.now() >= deadline) {
        return;
      }

      await new Promise<void>((resolve) => setTimeout(resolve, 5));
    }
  }

  private track<T>(result: Promise<T>) {
    this.inflight += 1;
    void result.then(this.settle, this.settle);

    return result;
  }

  private attachLink(
    link: Link,
    secret?: string,
    expected?: string,
    addr?: string,
    auto?: boolean,
  ) {
    const nodeLink = new NodeLink(link, {
      provider: this,
      startup: this.startup,
      secret: secret !== undefined ? secret : this.secret,
      cluster: this.cluster,
      passive: this.passive,
      maxInflight: this.maxInflight,
      maxInbound: this.maxInbound,
      heartbeatInterval: this.heartbeatInterval,
      heartbeatTimeout: this.heartbeatTimeout,
      handshakeTimeout: this.handshakeTimeout,
      maxInboundTimeout: this.maxInboundTimeout,
    });

    if (addr !== undefined) {
      this.dialed.set(nodeLink, addr);
    }

    this.nodeLinks.push(nodeLink);
    this.watcher.addSource(nodeLink);

    nodeLink.events.on("open", (peer) => {
      if (expected !== undefined && peer !== expected) {
        nodeLink.close("error", "peer id mismatch");

        if (addr !== undefined) {
          this.membership.forget(expected, addr);
        }

        return;
      }

      if (this.closed) {
        nodeLink.close();
        return;
      }

      if (!this.keepOutbound(nodeLink, peer, addr, auto)) {
        return;
      }

      this.adopted.add(nodeLink);
      this.events.emit("link-up", this.linkInfo(nodeLink));

      if (
        this.membership.attach(
          expected,
          addr,
          nodeLink.peerStartup,
          nodeLink.peerPassive,
        )
      ) {
        return;
      }

      this.notifyPeers(nodeLink);
    });
    nodeLink.events.on("peers", (members) =>
      this.receivePeers(members, nodeLink.local),
    );
    nodeLink.events.on("peersGone", (ids) => this.receivePeersGone(ids));
    nodeLink.events.on("bye", () =>
      this.membership.forgetByLink(nodeLink.peerId),
    );
    nodeLink.events.on("down", (instance, direct) => {
      if (direct) {
        this.forget(instance);
      }
    });
    nodeLink.events.on("drop", (error) => this.reportDrop(error));
    nodeLink.events.on("close", () => {
      if (
        addr !== undefined &&
        (nodeLink.closeCode === "HANDSHAKE_REJECTED" ||
          nodeLink.closeCode === "HANDSHAKE_TIMEOUT")
      ) {
        this.dialer.drop(addr);
        this.transport.drop(addr);
      }

      this.detach(nodeLink);
    });

    try {
      nodeLink.hello();
    } catch (err) {
      this.detach(nodeLink);
      nodeLink.close("close", "handshake failed");
      throw err;
    }

    return nodeLink;
  }

  private reportDrop(error: SwarmError) {
    this.drops.set(error.code, (this.drops.get(error.code) ?? 0) + 1);

    if (this.events.listenerCount("error") > 0) {
      this.events.emit("error", error);
    }
  }

  private dropDialed(nodeLink: NodeLink) {
    const addr = this.dialed.get(nodeLink);

    if (addr === undefined) {
      return;
    }

    nodeLink.close("dedupe", "duplicate link");
    this.dialer.drop(addr);
    this.transport.drop(addr);
  }

  private dropOutbound(nodeLink: NodeLink) {
    const addr = this.dialed.get(nodeLink);

    nodeLink.close("dedupe", "duplicate link");

    if (addr !== undefined) {
      this.dialer.drop(addr);
      this.transport.drop(addr);
    }
  }

  private keepOutbound(
    nodeLink: NodeLink,
    peer: string,
    addr?: string,
    auto?: boolean,
  ) {
    if (addr === undefined && auto !== true) {
      return true;
    }

    const outbound = this.nodeLinks.find(
      (existing) => existing !== nodeLink && existing.peerId === peer,
    );

    if (outbound === undefined) {
      const inbound = this.nodeHub.links.some(
        (existing) => existing.peerId === peer,
      );

      if (addr === undefined || this.nodeId <= peer || !inbound) {
        return true;
      }

      this.dropOutbound(nodeLink);

      return false;
    }

    if (auto === true) {
      this.dropDialed(outbound);

      return true;
    }

    this.dropOutbound(nodeLink);

    return false;
  }

  leave(nodeId: string) {
    this.checkOpen();

    this.membership.leave(nodeId);

    for (const nodeLink of [...this.nodeLinks, ...this.nodeHub.links]) {
      if (nodeLink.peerId !== nodeId) {
        continue;
      }

      const addr = this.dialed.get(nodeLink);

      nodeLink.close("close", "peer removed");

      if (addr !== undefined) {
        this.dialer.drop(addr);
        this.transport.drop(addr);
      }
    }

    return this;
  }

  private detach(nodeLink: NodeLink) {
    this.dialed.delete(nodeLink);

    const adopted = this.adopted.delete(nodeLink);
    const index = this.nodeLinks.indexOf(nodeLink);

    if (index >= 0) {
      this.nodeLinks.splice(index, 1);

      if (adopted) {
        this.events.emit("link-down", this.linkDownInfo(nodeLink));
      }
    }

    this.watcher.removeSource(nodeLink);
    this.membership.linkDown(nodeLink.peerId);
  }

  private eachLink(visit: (nodeLink: NodeLink) => void) {
    for (const nodeLink of [...this.nodeLinks, ...this.nodeHub.links]) {
      visit(nodeLink);
    }
  }

  private eachPeerLink(visit: (nodeLink: NodeLink, peerId: string) => void) {
    this.eachLink((nodeLink) => {
      if (nodeLink.peerId !== undefined) {
        visit(nodeLink, nodeLink.peerId);
      }
    });
  }

  private linkedPeers() {
    const linked = new Set<string>();

    this.eachPeerLink((_nodeLink, peerId) => linked.add(peerId));

    return linked;
  }

  private peersFrames(links: NodeLink[], ups?: NodeMember[]) {
    if (links.length === 0) {
      return [];
    }

    const { local } = links[0];
    const limit = links.some((link) => link.transport !== "port")
      ? maxEnvelopeSize
      : Infinity;
    const members =
      ups === undefined
        ? this.membership.shared(local)
        : this.shareable(ups, local);

    if (members.length === 0) {
      return ups === undefined ? [peersFrame(this.nodeId, [])] : [];
    }

    const { chunks, dropped } = chunk(
      members,
      (batch) => peersFrame(this.nodeId, batch),
      limit,
    );

    for (const { error } of dropped) {
      this.reportDrop(error);
    }

    return chunks.map(({ frame }) => frame);
  }

  private shareable(members: NodeMember[], local: boolean) {
    if (local) {
      return members;
    }

    const visible = new Set(
      this.membership.shared(false).map((member) => member.id),
    );

    return members.filter((member) => visible.has(member.id));
  }

  private notifyPeers(nodeLink: NodeLink) {
    for (const frame of this.peersFrames([nodeLink])) {
      nodeLink.notify(frame);
    }
  }

  private receivePeers(members: NodeMember[], local: boolean) {
    this.membership.learn(members, local);
  }

  private receivePeersGone(ids: string[]) {
    const linked = this.linkedPeers();

    for (const id of ids) {
      if (linked.has(id)) {
        continue;
      }

      this.membership.leave(id);
    }
  }

  private broadcastPeers(ups: NodeMember[], downs: string[]) {
    for (const member of ups) {
      this.pendingDowns.delete(member.id);
      this.pendingUps.set(member.id, member);
    }

    for (const id of downs) {
      this.pendingUps.delete(id);
      this.pendingDowns.add(id);
    }

    if (this.gossip !== undefined || this.closed) {
      return;
    }

    this.gossip = setTimeout(() => {
      this.gossip = undefined;
      this.flushPending();
    }, gossipDelay);
  }

  private flushPending() {
    const ups = [...this.pendingUps.values()];
    const downs = [...this.pendingDowns];

    this.pendingUps.clear();
    this.pendingDowns.clear();

    if (ups.length === 0 && downs.length === 0) {
      return;
    }

    this.flushPeers(ups, downs);
  }

  private flushPeers(ups: NodeMember[] | undefined, downs: string[]) {
    const local: NodeLink[] = [];
    const remote: NodeLink[] = [];

    this.eachPeerLink((nodeLink) =>
      (nodeLink.local ? local : remote).push(nodeLink),
    );

    for (const links of [local, remote]) {
      for (const frame of this.peersFrames(links, ups)) {
        for (const nodeLink of links) {
          nodeLink.notify(frame);
        }
      }

      if (downs.length > 0) {
        const frame = peersGoneFrame(this.nodeId, downs);

        for (const nodeLink of links) {
          nodeLink.notify(frame);
        }
      }
    }
  }
}

export type NodeOptions = Partial<NodeConfig>;

export function createNode(options: NodeOptions = {}) {
  const cluster = options.cluster === undefined ? "default" : options.cluster;
  return new Node(Object.assign({}, options, { cluster }));
}
