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
import { createEpoch } from "./epoch.ts";
import { SwarmError } from "./errors.ts";
import { reportError, rethrowAsync } from "./events.ts";
import { isAdvertisable, parseUrl } from "./address.ts";
import { NodeLocal } from "./nodelocal.ts";
import { LinkPort } from "./linkport.ts";
import { NodeLink } from "./nodelink.ts";
import { Discovery } from "./discovery.ts";
import { Membership } from "./membership.ts";
import { PubSub } from "./pubsub.ts";
import { Router, maxHopsLimit } from "./router.ts";
import { Transport } from "./transport.ts";
import { defaultClientOptions } from "./client.ts";
import { assertTimeout, isTimeout, withTimeout } from "./timeout.ts";
import { isPassiveMode } from "./envelope.ts";
import { changeFrame, peersGoneFrame, peersFrame } from "./frame.ts";
import { chunk, envelopeLimit } from "./chunk.ts";
import { Registry, isInstanceMeta } from "./registry.ts";
import type { ErrorCode } from "./errors.ts";
import type { WaitOptions } from "./timeout.ts";
import type { LinkCloseReason, Provider } from "./nodelink.ts";
import type { PassiveMode } from "./envelope.ts";
import type { NodeMember } from "./membership.ts";
import type { Candidate, ConnectOptions, ListenOptions } from "./transport.ts";
import type { LinkTransport } from "./link.ts";
import type { PortLike } from "./linkport.ts";
import type { Methods, TopicHandler } from "./nodelocal.ts";
import type { MulticastOptions } from "./multicast.ts";
import type { DiscoveryEndpoint, DiscoveryOptions } from "./discovery.ts";
import type { WsTlsOptions } from "./wsclient.ts";
import type {
  Instance,
  InstanceMeta,
  WatchEvent,
  WatchHandler,
} from "./registry.ts";

export type CallOptions = {
  timeout?: number;
  ttl?: number;
  signal?: AbortSignal;
};

export type PublishOptions = {
  ttl?: number;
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
  connectTimeout?: number;
  retryDelay?: number;
  maxRetryDelay?: number;
  maxInflight?: number;
  maxInbound?: number;
  maxInboundTimeout?: number;
  multicast?: boolean | MulticastOptions;
  discovery?: boolean | DiscoveryOptions;
  tls?:
    | Record<string, WsTlsOptions>
    | ((origin: string) => WsTlsOptions | undefined);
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

export type NodeInfo = {
  nodeId: string;
  startup: number;
  cluster: string;
  services: Instance[];
  members: NodeMember[];
  links: NodeLinkInfo[];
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
const defaultHandshakeTimeout = 15000;
const defaultHeartbeatInterval = 15000;
const defaultHeartbeatTimeout = 45000;
const defaultDialTtl = 24 * 60 * 60 * 1000;

function assertHops(ttl: number, max: number) {
  if (!Number.isSafeInteger(ttl) || ttl < 1 || ttl > max) {
    throw new SwarmError(
      "rejected",
      "INVALID_HOPS",
      `ttl must be between 1 and ${max}`,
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

export class Node {
  readonly nodeId = randomId();
  readonly startup = Date.now();
  readonly epoch = createEpoch();
  readonly passive: false | PassiveMode;
  readonly cluster: string;
  readonly secret: string;
  readonly events = eventlite<NodeEvents>({
    allowDuplicate: true,
    isolate: { onError: rethrowAsync },
  });

  private readonly registry = new Registry(this.epoch.child(), (error) =>
    reportError(this.events, error),
  );
  private readonly nodeLocal = new NodeLocal(
    this.nodeId,
    this.epoch.child(),
    this.registry,
    (error) => reportError(this.events, error),
  );
  private readonly nodeLinks: NodeLink[] = [];
  private readonly discoveredEndpoints = new Map<string, DiscoveryEndpoint>();
  private readonly vanishedEndpoints = new Set<string>();
  private readonly transport: Transport;
  private readonly membership: Membership;
  private readonly pubsub: PubSub;
  private readonly router: Router;
  private readonly discovery: Discovery;
  private readonly drops = new Map<string, number>();
  private readonly connecting = new Map<string, number>();
  private relayScheduled = false;
  private readonly callTimeout: number;
  private readonly maxHops: number;
  private readonly maxInflight: number | undefined;
  private readonly maxInbound: number | undefined;
  private readonly heartbeatInterval: number;
  private readonly heartbeatTimeout: number;
  private readonly handshakeTimeout: number;
  private readonly maxInboundTimeout: number | undefined;
  private readonly settle = () => {
    this.inflight -= 1;
  };

  private inflight = 0;
  private readonly pendingUps = new Map<string, NodeMember>();
  private readonly pendingDowns = new Set<string>();
  private gossip: ReturnType<typeof setTimeout> | undefined;
  private reconcileScheduled = false;

  private readonly accepting = this.epoch.child();
  private readonly provider: Provider = {
    registrations: () => this.registrations(),
    invoke: (
      service,
      method,
      args,
      timeout,
      ttl,
      source,
      target,
      signal,
      startedAt,
    ) =>
      this.invoke(
        service,
        method,
        args,
        timeout,
        ttl,
        source,
        target,
        signal,
        startedAt,
      ),
    publish: (topic, data, origin, from, seq, ttl) => {
      this.checkOpen();
      this.pubsub.publish(topic, data, origin, from, seq, ttl);
    },
  };

  constructor(config: NodeConfig) {
    this.cluster = config.cluster;
    this.secret = config.secret ?? "";

    const passive = config.passive ?? false;

    if (passive !== false && !isPassiveMode(passive)) {
      throw new SwarmError(
        "rejected",
        "REJECTED",
        `unknown passive mode: ${String(passive)}`,
      );
    }

    this.passive = passive;

    this.callTimeout = config.callTimeout ?? 5000;

    assertTimeout(this.callTimeout);

    const memberTtl = config.memberTtl ?? 60000;
    const dialTtl = config.dialTtl ?? defaultDialTtl;

    this.maxHops = config.maxHops ?? defaultMaxHops;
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

    if (memberTtl <= this.heartbeatInterval) {
      throw new SwarmError(
        "rejected",
        "INVALID_TIMEOUT",
        "memberTtl must be greater than heartbeatInterval",
      );
    }

    if (!Number.isSafeInteger(dialTtl) || dialTtl < 1) {
      throw new SwarmError(
        "rejected",
        "INVALID_TIMEOUT",
        "dialTtl must be a positive integer",
      );
    }

    this.handshakeTimeout = config.handshakeTimeout ?? defaultHandshakeTimeout;
    this.maxInboundTimeout = config.maxInboundTimeout;

    assertTimeout(this.handshakeTimeout);

    if (this.maxInboundTimeout !== undefined) {
      assertTimeout(this.maxInboundTimeout);
    }

    const connectTimeout =
      config.connectTimeout ?? defaultClientOptions.connectTimeout;
    const retryDelay = config.retryDelay ?? defaultClientOptions.retryDelay;
    const maxRetryDelay =
      config.maxRetryDelay ?? defaultClientOptions.maxRetryDelay;

    assertTimeout(connectTimeout);

    if (!isTimeout(retryDelay)) {
      throw new SwarmError(
        "rejected",
        "INVALID_TIMEOUT",
        "invalid retry delay",
      );
    }

    if (!isTimeout(maxRetryDelay)) {
      throw new SwarmError(
        "rejected",
        "INVALID_TIMEOUT",
        "invalid retry delay",
      );
    }

    if (maxRetryDelay < retryDelay) {
      throw new SwarmError(
        "rejected",
        "INVALID_TIMEOUT",
        "invalid retry delay",
      );
    }

    const tlsFor = this.tlsResolver(config.tls);

    this.transport = new Transport({
      cluster: this.cluster,
      handshakeTimeout: this.handshakeTimeout,
      dialTtl,
      connectTimeout,
      retryDelay,
      maxRetryDelay,
      epoch: this.epoch.child(),
      nodeId: this.nodeId,
      link: (candidate) => this.attachLink(candidate),
      onError: (error) => reportError(this.events, error),
      tlsFor,
    });

    this.membership = new Membership({
      epoch: this.epoch.child(),
      id: this.nodeId,
      memberTtl,
      broadcast: (ups, downs) => this.broadcastPeers(ups, downs),
      onUp: (member) => this.events.emit("member-up", member),
      onDown: (member, reason) => this.memberDown(member, reason),
    });

    this.pubsub = new PubSub({
      epoch: this.epoch.child(),
      nodeId: this.nodeId,
      maxHops: this.maxHops,
      links: () => this.peerLinks(),
      local: (topic, data, origin) =>
        this.nodeLocal.publish(topic, data, origin),
      drop: (error) => this.reportDrop(error),
    });

    this.router = new Router({
      nodeId: this.nodeId,
      local: this.nodeLocal,
      maxHops: this.maxHops,
      callTimeout: this.callTimeout,
      links: () => this.peerLinks(),
      instances: (service) => this.registry.instances(service),
      watch: (service, handler) => this.registry.watch(service, handler),
    });

    const multicast =
      config.multicast === true
        ? {}
        : config.multicast === false
          ? undefined
          : config.multicast;

    this.discovery = new Discovery({
      epoch: this.epoch.child(),
      nodeId: this.nodeId,
      cluster: this.cluster,
      secret: this.secret,
      passive: this.passive === false ? undefined : this.passive,
      multicast,
      discovery: config.discovery,
      learn: (entries, local) => this.learn(entries, local),
      self: () => this.membership.self(),
      accept: (socket) => this.transport.accept(socket),
      endpoints: (endpoints) => this.setDiscoveredEndpoints(endpoints),
      onError: (error) => reportError(this.events, error),
      onReady: (directory) => this.events.emit("discovery", directory),
    });

    this.registry.watch((event) => this.relay(event));

    if (config.discovery) {
      void this.discovery.startUnix();
    }

    if (config.multicast) {
      void this.discovery.startMulticast();
    }
  }

  get isClosed() {
    return !this.epoch.live;
  }

  get isOpen() {
    return this.accepting.live;
  }

  registrations(service?: string) {
    return this.registry.instances(service);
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

  info(): NodeInfo {
    const links = this.peerLinks();

    return {
      nodeId: this.nodeId,
      startup: this.startup,
      cluster: this.cluster,
      services: this.registry.instances(),
      members: this.membership.members(),
      links: links.map((link) => this.linkInfo(link)),
      multicast: this.discovery.multicastActive,
      unix: this.discovery.unixActive,
      health: {
        inflight: this.inflight,
        relay: links.reduce((total, link) => total + link.pendingSize, 0),
        drops: Object.fromEntries(this.drops),
      },
    };
  }

  register(service: string, methods: Methods, meta: InstanceMeta) {
    this.checkOpen();

    if (typeof service !== "string") {
      throw new SwarmError("rejected", "REJECTED", "service must be a string");
    }

    if (typeof methods !== "object" || methods === null) {
      throw new SwarmError("rejected", "REJECTED", "methods must be an object");
    }

    if (!isInstanceMeta(meta)) {
      throw new SwarmError("rejected", "REJECTED", "meta is not instance meta");
    }

    this.nodeLocal.register(service, methods, { ...meta });

    return this;
  }

  unregister(service: string, methods?: Methods) {
    this.checkNotClosed();
    this.nodeLocal.unregister(service, methods);

    return this;
  }

  async attach(port: PortLike) {
    this.checkOpen();

    const nodeLink = this.attachLink({
      link: new LinkPort(port, this.nodeId, this.epoch.child(), (error) =>
        reportError(this.events, error),
      ),
      inbound: false,
      managed: false,
    });

    await nodeLink.ready();

    return this;
  }

  async join(port: PortLike) {
    this.checkOpen();

    const nodeLink = this.attachLink({
      link: new LinkPort(port, this.nodeId, this.epoch.child(), (error) =>
        reportError(this.events, error),
      ),
      inbound: true,
      managed: false,
    });

    await nodeLink.ready();

    return this;
  }

  async listen(options: ListenOptions) {
    this.checkOpen();

    const advertised =
      options.advertise !== undefined ? parseUrl(options.advertise) : undefined;

    if (advertised !== undefined && !isAdvertisable(advertised.host)) {
      throw new SwarmError(
        "rejected",
        "REJECTED",
        `invalid advertise host: ${advertised.host}`,
      );
    }

    const server = await this.transport.open(options);

    if (!this.isOpen) {
      this.transport.close(server);
      throw new SwarmError(
        "rejected",
        "CLOSED",
        this.isClosed ? "node is closed" : "node is draining",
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

      const suffix = advertised.path === "/" ? "" : advertised.path;

      const self = {
        id: this.nodeId,
        addr: `${scheme}//${name}:${advertised.port}${suffix}`,
        startup: this.startup,
        passive: this.passive === false ? undefined : this.passive,
      };

      this.membership.upsertSelf(self);
      this.discovery.announce();
      this.scheduleReconcile();
    }

    return { host: server.host, port: server.port };
  }

  async connect(options: ConnectOptions) {
    this.checkOpen();

    const addr = parseUrl(options.url).address;
    const pending = this.connecting.get(addr) ?? 0;

    this.connecting.set(addr, pending + 1);

    try {
      const nodeLink = await this.transport.connect(options);

      try {
        await withTimeout(nodeLink.ready(), { signal: options.signal });
      } catch (err) {
        const peer = nodeLink.peerId;

        if (
          nodeLink.closeReason !== "dedupe" ||
          peer === undefined ||
          !this.linkedPeers().has(peer)
        ) {
          throw err;
        }
      }

      if (!this.isOpen) {
        const reason = this.isClosed ? "node is closed" : "node is draining";

        nodeLink.close("close", reason);
        throw new SwarmError("rejected", "CLOSED", reason, false);
      }

      this.transport.claim(nodeLink);
      this.scheduleReconcile();

      return this;
    } finally {
      const remaining = (this.connecting.get(addr) ?? 1) - 1;

      if (remaining > 0) {
        this.connecting.set(addr, remaining);
      } else {
        this.connecting.delete(addr);
        this.transport.discard(addr);
      }
    }
  }

  disconnect(url: string | URL) {
    this.checkNotClosed();

    const addr = parseUrl(url).address;

    if (this.connecting.has(addr)) {
      this.transport.drop(addr);
    } else {
      this.transport.drop(addr, "connect");
    }

    this.scheduleReconcile();

    return this;
  }

  call(
    service: string,
    method: string,
    args: unknown[] = [],
    options?: CallOptions,
  ) {
    return this.invokeCall(service, method, args, options);
  }

  callTo(
    nodeId: string,
    service: string,
    method: string,
    args: unknown[] = [],
    options?: CallOptions,
  ) {
    return this.invokeCall(service, method, args, options, nodeId);
  }

  private invokeCall(
    service: string,
    method: string,
    args: unknown[],
    options?: CallOptions,
    target?: string,
  ) {
    const timeout = options?.timeout ?? this.callTimeout;

    try {
      this.checkOpen();

      if (options?.ttl !== undefined) {
        assertHops(options.ttl, this.maxHops);
      }

      const result = this.invoke(
        service,
        method,
        args,
        timeout,
        options?.ttl ?? this.maxHops,
        undefined,
        target,
        options?.signal,
      );

      return options?.signal === undefined
        ? result
        : withTimeout(result, { signal: options.signal });
    } catch (err) {
      return Promise.reject(err);
    }
  }

  private invoke(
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
      ? this.registry.watch(service)
      : this.registry.watch(service, handler as WatchHandler);
  }

  waitFor(service: string, options?: WaitOptions) {
    try {
      this.checkOpen();
    } catch (err) {
      return Promise.reject(err);
    }

    const unsubscribes: Array<() => void> = [];

    const value = new Promise<Instance>((resolve, reject) => {
      unsubscribes.push(
        this.watch(service, (event) => {
          if (event.type === "up" && event.instance.meta.phase === "owner") {
            resolve(event.instance);
          }
        }),
      );

      unsubscribes.push(
        this.events.on("close", () =>
          reject(new SwarmError("rejected", "CLOSED", "node is closed", false)),
        ),
      );
    });

    return withTimeout(value, options, {
      timeoutError: () =>
        new SwarmError("timeout", "TIMEOUT", `wait timed out: ${service}`),
      onSettle: () => {
        for (const unsubscribe of unsubscribes) {
          unsubscribe();
        }
      },
    });
  }

  subscribe(topic: string, handler: TopicHandler) {
    this.checkOpen();
    return this.nodeLocal.subscribe(topic, handler);
  }

  publish(topic: string, data: unknown, options?: PublishOptions) {
    this.checkOpen();

    if (options?.ttl !== undefined) {
      assertHops(options.ttl, this.maxHops);
    }

    return this.pubsub.publish(
      topic,
      data,
      undefined,
      undefined,
      undefined,
      options?.ttl,
    );
  }

  close(): void;
  close(options: { drain: number }): Promise<void>;
  close(options?: { drain?: number }) {
    const drain = options?.drain;

    if (drain === undefined) {
      this.shutdown();

      return;
    }

    if (drain === 0) {
      this.shutdown();

      return Promise.resolve();
    }

    assertTimeout(drain);

    this.accepting.abort();

    this.nodeLocal.drain();

    for (const nodeLink of this.nodeLinks) {
      nodeLink.drainInbound();
    }

    return this.idle(drain).then(() => this.shutdown());
  }

  private shutdown() {
    if (this.epoch.ended) {
      return;
    }

    if (this.gossip !== undefined) {
      clearTimeout(this.gossip);
      this.gossip = undefined;
    }

    const links = [...this.nodeLinks];

    for (const nodeLink of links) {
      nodeLink.bye();
    }

    this.epoch.abort();
    this.events.emit("close");

    for (const nodeLink of links) {
      nodeLink.close();
    }

    this.transport.dispose();
  }

  async callAll(
    service: string,
    method: string,
    args: unknown[] = [],
    options?: CallOptions,
  ) {
    this.checkOpen();

    assertCall(service, method, args);
    assertTimeout(options?.timeout ?? this.callTimeout);

    if (options?.ttl !== undefined) {
      assertHops(options.ttl, this.maxHops);
    }

    return this.track(this.router.callAll(service, method, args, options));
  }

  private relay(event: WatchEvent) {
    const change = changeFrame(event.type, event.instance);

    this.eachPeerLink((nodeLink) => nodeLink.stage(change));

    if (this.relayScheduled) {
      return;
    }

    this.relayScheduled = true;
    queueMicrotask(() => this.flushRelay());
  }

  private flushRelay() {
    this.relayScheduled = false;

    if (!this.epoch.live) {
      return;
    }

    this.eachPeerLink((nodeLink) => nodeLink.flush());
  }

  private forget(instance: Instance) {
    for (const nodeLink of this.nodeLinks) {
      if (nodeLink.has(instance.service, instance.nodeId)) {
        nodeLink.forget(instance);
      }
    }
  }

  private checkOpen() {
    this.checkNotClosed();

    if (!this.accepting.live) {
      throw new SwarmError("rejected", "CLOSED", "node is draining", false);
    }
  }

  private checkNotClosed() {
    if (!this.epoch.live) {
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

  private attachLink(candidate: Candidate): NodeLink {
    const { link, inbound, managed, addr, expected } = candidate;
    const nodeLink = new NodeLink(link, {
      epoch: this.epoch.child(),
      registry: this.registry,
      provider: this.provider,
      inbound,
      managed,
      addr,
      startup: this.startup,
      secret: this.secret,
      cluster: this.cluster,
      passive: this.passive,
      maxInflight: this.maxInflight,
      maxInbound: this.maxInbound,
      heartbeatInterval: this.heartbeatInterval,
      heartbeatTimeout: this.heartbeatTimeout,
      handshakeTimeout: this.handshakeTimeout,
      maxInboundTimeout: this.maxInboundTimeout,
      onError: (error) => reportError(this.events, error),
    });

    this.nodeLinks.push(nodeLink);

    nodeLink.events.on("open", (peer) => {
      if (expected !== undefined && peer !== expected) {
        nodeLink.close("error", "peer id mismatch");
        this.membership.forget(expected);
        return;
      }

      if (!this.epoch.live) {
        nodeLink.close();
        return;
      }

      const explicit =
        !nodeLink.managed ||
        (nodeLink.addr !== undefined &&
          (this.transport.ownerOf(nodeLink.addr) === "connect" ||
            this.connecting.has(nodeLink.addr)));

      if (!explicit && this.membership.isExcluded(peer)) {
        nodeLink.close("error", "peer is excluded");
        return;
      }

      if (!this.ownsEdge(nodeLink, peer)) {
        return;
      }

      if (explicit) {
        this.membership.admit(peer);
      } else {
        this.membership.linkUp(peer);
      }

      nodeLink.adopt();

      this.events.emit("link-up", this.linkInfo(nodeLink));
      this.notifyPeers(nodeLink);
      this.scheduleReconcile();
    });

    nodeLink.events.on("alive", () => this.membership.touch(nodeLink.peerId));

    nodeLink.events.on("peers", (members) =>
      this.learn(members, nodeLink.local),
    );

    nodeLink.events.on("peersGone", (ids) => this.peersGone(ids));

    nodeLink.events.on("bye", () => {
      this.membership.depart(nodeLink.peerId);
      this.scheduleReconcile();
    });

    nodeLink.events.on("down", (instance, direct) => {
      if (direct) {
        this.forget(instance);
      }
    });

    nodeLink.events.on("drop", (error) => this.reportDrop(error));

    nodeLink.events.on("close", () => {
      const addr = nodeLink.addr;

      if (
        !nodeLink.adopted &&
        addr !== undefined &&
        this.transport.ownerOf(addr) !== "auto"
      ) {
        this.transport.release(nodeLink);
      } else if (
        addr !== undefined &&
        this.vanishedEndpoints.delete(addr)
      ) {
        this.transport.drop(addr, "auto");
      }

      this.detach(nodeLink);
      this.scheduleReconcile();
    });

    if (!nodeLink.inbound) {
      try {
        nodeLink.hello();
      } catch (err) {
        this.detach(nodeLink);
        nodeLink.close("close", "handshake failed");
        throw err;
      }
    }

    return nodeLink;
  }

  private reportDrop(error: SwarmError) {
    this.drops.set(error.code, (this.drops.get(error.code) ?? 0) + 1);

    if (this.events.listenerCount("error") > 0) {
      this.events.emit("error", error);
    }
  }

  private ownsEdge(nodeLink: NodeLink, peer: string) {
    if (!nodeLink.managed) {
      return true;
    }

    const others = this.nodeLinks.filter(
      (existing) =>
        existing !== nodeLink &&
        existing.managed &&
        existing.adopted &&
        existing.peerId === peer,
    );

    if (others.length === 0) {
      return true;
    }

    const preferred = this.nodeId < peer ? !nodeLink.inbound : nodeLink.inbound;

    if (preferred) {
      for (const other of others) {
        this.closeDup(other);
      }

      return true;
    }

    this.closeDup(nodeLink);
    return false;
  }

  private closeDup(nodeLink: NodeLink) {
    this.dropLink(nodeLink, "dedupe", "duplicate link");
  }

  private dropLink(
    nodeLink: NodeLink,
    reason: LinkCloseReason,
    message: string,
  ) {
    this.transport.release(nodeLink);
    nodeLink.close(reason, message);
  }

  leave(nodeId: string) {
    this.checkOpen();

    this.membership.leave(nodeId);

    for (const nodeLink of [...this.nodeLinks]) {
      if (!nodeLink.adopted || nodeLink.peerId !== nodeId) {
        continue;
      }

      this.dropLink(nodeLink, "close", "peer removed");
    }

    for (const endpoint of this.discoveredEndpoints.values()) {
      if (endpoint.nodeId === nodeId) {
        this.transport.drop(endpoint.addr, "auto");
      }
    }

    this.scheduleReconcile();

    return this;
  }

  private detach(nodeLink: NodeLink) {
    const index = this.nodeLinks.indexOf(nodeLink);

    if (index >= 0) {
      this.nodeLinks.splice(index, 1);

      if (nodeLink.adopted) {
        this.events.emit("link-down", this.linkDownInfo(nodeLink));
      }
    }

    this.membership.linkDown(nodeLink.peerId);
  }

  private peerLinks() {
    return this.nodeLinks.filter((nodeLink) => nodeLink.adopted);
  }

  private eachPeerLink(visit: (nodeLink: NodeLink, peerId: string) => void) {
    for (const nodeLink of this.peerLinks()) {
      if (nodeLink.peerId !== undefined) {
        visit(nodeLink, nodeLink.peerId);
      }
    }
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
    const limit = links.reduce(
      (current, link) => Math.min(current, envelopeLimit(link.transport)),
      Infinity,
    );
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

  private learn(entries: NodeMember[], local: boolean) {
    const { ups, replaced } = this.membership.learn(entries, local);

    for (const addr of replaced) {
      this.transport.heal(addr);
    }

    for (const member of ups) {
      this.transport.keep(member.addr);
    }

    this.scheduleReconcile();
  }

  private peersGone(ids: string[]) {
    const linked = this.linkedPeers();

    for (const id of ids) {
      if (!linked.has(id)) {
        this.membership.depart(id);
      }
    }
  }

  private tlsResolver(
    tls: NodeConfig["tls"],
  ): (origin: string) => WsTlsOptions | undefined {
    if (typeof tls === "function") {
      return tls;
    }

    const table = new Map<string, WsTlsOptions>();

    if (tls !== undefined) {
      for (const [addr, options] of Object.entries(tls)) {
        const parsed = parseUrl(addr);

        if (!parsed.secure) {
          throw new SwarmError(
            "rejected",
            "REJECTED",
            `tls requires a wss address: ${addr}`,
          );
        }

        const key = parsed.origin;

        if (table.has(key)) {
          throw new SwarmError(
            "rejected",
            "REJECTED",
            `duplicate tls address: ${addr}`,
          );
        }

        table.set(key, { ...options });
      }
    }

    return (origin) => table.get(origin);
  }

  private memberDown(member: NodeMember, reason: "forget" | "expire") {
    this.events.emit("member-down", member);

    if (reason === "expire") {
      this.transport.heal(member.addr);
    } else {
      this.transport.drop(member.addr, "auto");
    }

    this.scheduleReconcile();
  }

  private scheduleReconcile() {
    if (this.reconcileScheduled || !this.epoch.live) {
      return;
    }

    this.reconcileScheduled = true;
    queueMicrotask(() => {
      this.reconcileScheduled = false;
      if (this.epoch.live) {
        this.flushReconcile();
      }
    });
  }

  private flushReconcile() {
    const linked = this.linkedPeers();

    for (const member of this.membership.members()) {
      if (member.id === this.nodeId) {
        continue;
      }

      if (linked.has(member.id)) {
        this.transport.keep(member.addr);
        continue;
      }

      if (
        this.shouldDial(member.id, member.passive) &&
        !this.transport.has(member.addr)
      ) {
        this.transport.dial(member.addr, member.id);
      }
    }

    for (const endpoint of this.discoveredEndpoints.values()) {
      if (
        !this.shouldDial(endpoint.nodeId, endpoint.passive) ||
        this.membership.isExcluded(endpoint.nodeId) ||
        linked.has(endpoint.nodeId)
      ) {
        continue;
      }

      if (!this.transport.has(endpoint.addr)) {
        this.transport.dialPath(
          endpoint.addr,
          endpoint.target,
          endpoint.nodeId,
        );
      }
    }
  }

  private setDiscoveredEndpoints(endpoints: DiscoveryEndpoint[]) {
    if (!this.epoch.live) {
      return;
    }

    const present = new Set(endpoints.map((endpoint) => endpoint.addr));

    for (const addr of [...this.discoveredEndpoints.keys()]) {
      if (present.has(addr)) {
        continue;
      }

      this.discoveredEndpoints.delete(addr);

      if (
        this.nodeLinks.some(
          (nodeLink) => nodeLink.addr === addr && nodeLink.adopted,
        )
      ) {
        this.vanishedEndpoints.add(addr);
      } else {
        this.transport.drop(addr, "auto");
      }
    }

    for (const endpoint of endpoints) {
      this.discoveredEndpoints.set(endpoint.addr, endpoint);
      this.vanishedEndpoints.delete(endpoint.addr);
    }

    this.scheduleReconcile();
  }

  private shouldDial(peerId: string, passive: PassiveMode | undefined) {
    if (this.passive !== false) {
      return false;
    }

    if (passive !== undefined || this.membership.self().length === 0) {
      return true;
    }

    return this.nodeId < peerId;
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

    if (this.gossip !== undefined || !this.epoch.live) {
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

export function createNode(options?: NodeOptions) {
  const cluster = options?.cluster ?? "default";
  return new Node(Object.assign({}, options, { cluster }));
}
