/*
 * nodelink.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { eventlite } from "eventlite.js";
import { isRetriable, messageOf, SwarmError } from "./errors.ts";
import { rethrowAsync } from "./events.ts";
import { protocolVersion } from "./envelope.ts";
import { PendingCalls } from "./pending.ts";
import type { Registry } from "./registry.ts";
import { signToken, verifyToken } from "./token.ts";
import { changesFrame, frame, upChange } from "./frame.ts";
import { chunk, envelopeLimit } from "./chunk.ts";
import type { ErrorCode } from "./errors.ts";
import type { Frame } from "./frame.ts";
import type { Link } from "./link.ts";
import type {
  Envelope,
  PassiveMode,
  PeerEntry,
  UpEnvelope,
} from "./envelope.ts";
import type { Instance, Observable, WatchHandler } from "./registry.ts";
import type { Epoch } from "./epoch.ts";

type NodeLinkEvents = {
  open: (peerId: string) => void;
  peers: (members: PeerEntry[]) => void;
  peersGone: (ids: string[]) => void;
  down: (instance: Instance, direct: boolean) => void;
  bye: () => void;
  drop: (error: SwarmError) => void;
  close: () => void;
};

const defaultHandshakeTimeout = 15000;
const defaultMaxInboundTimeout = 60000;
const maxSendFailures = 3;

function isDataFailure(error: unknown) {
  if (!(error instanceof Error)) {
    return false;
  }

  if (error.name === "DataCloneError") {
    return true;
  }

  return (
    error instanceof SwarmError &&
    (error.code === "ENVELOPE_INVALID" || error.code === "CLONE_FAILED")
  );
}

function isCongestion(error: unknown): error is SwarmError {
  return error instanceof SwarmError && error.code === "CONGESTED";
}

export type LinkCloseReason = "error" | "bye" | "timeout" | "dedupe" | "close";

export interface Provider {
  registrations(): Instance[];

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
  ): unknown;

  publish(
    topic: string,
    data: unknown,
    origin: string,
    from: string,
    id: string,
    ttl: number,
  ): void;
}

export type NodeLinkConfig = {
  provider: Provider;
  startup: number;
  secret: string;
  cluster: string;
  passive: false | PassiveMode;
  heartbeatInterval: number;
  heartbeatTimeout: number;
  handshakeTimeout?: number;
  maxInflight?: number;
  maxInbound?: number;
  maxInboundTimeout?: number;
  epoch: Epoch;
  registry: Registry;
  onError?: (error: unknown) => void;
};

export class NodeLink implements Observable {
  readonly events = eventlite<NodeLinkEvents>({
    allowDuplicate: true,
    isolate: { onError: (error) => this.onError(error) },
  });
  readonly secret: string;
  readonly cluster: string;
  readonly passive: false | PassiveMode;

  private readonly onError: (error: unknown) => void;

  private readonly epoch: Epoch;
  private readonly registry: Registry;
  private readonly pending = new PendingCalls();
  private readonly inbound = new Map<string, AbortController>();
  private readonly provider: Provider;
  private readonly startup: number;
  private readonly link: Link;
  private readonly heartbeatInterval: number;
  private readonly heartbeatTimeout: number;
  private readonly handshakeTimeout: number;
  private readonly maxInflight: number | undefined;
  private readonly maxInbound: number | undefined;
  private readonly maxInboundTimeout: number;
  private readonly unsubscribes: Array<() => void>;
  private peer?: string;
  peerStartup?: number;
  peerCluster?: string;
  peerPassive: PassiveMode | undefined;
  private opened = false;
  private reason: LinkCloseReason = "close";
  private reasonCode: ErrorCode = "CLOSED";
  private reasonMessage = "link is closed";
  private lastSeen = Date.now();
  private heartbeat?: ReturnType<typeof setInterval>;
  private handshakeTimer?: ReturnType<typeof setTimeout>;
  private pingAt?: number;
  private rtt?: number;
  private failures = 0;

  private readonly onEnvelope = (message: Envelope) => {
    if (!this.epoch.live) {
      return;
    }

    this.lastSeen = Date.now();

    switch (message.t) {
      case "hello":
        this.handshake(message, true);
        return;

      case "accept":
        this.handshake(message, false);
        return;

      case "changes":
        if (this.peer === undefined || this.passive === "leaf") {
          return;
        }

        for (const change of message.items) {
          if (change.from === this.link.nodeId) {
            continue;
          }

          if (change.t === "up") {
            this.registry.assert(
              this,
              change.service,
              change.from,
              change.meta,
            );
            continue;
          }

          const instance = this.registry.retract(
            this,
            change.service,
            change.from,
          );

          if (instance !== undefined) {
            this.events.emit("down", instance, this.peer === change.from);
          }
        }
        return;

      case "call": {
        if (
          this.peer === undefined ||
          message.from !== this.peer ||
          message.to !== this.link.nodeId
        ) {
          return;
        }

        const startedAt = Date.now();

        if (this.inbound.has(message.id)) {
          this.events.emit(
            "drop",
            new SwarmError(
              "failed",
              "DUPLICATE_CALL",
              "call id is already in flight",
              false,
            ),
          );
          return;
        }

        if (
          this.maxInbound !== undefined &&
          this.inbound.size >= this.maxInbound
        ) {
          this.sendFailure(
            message.id,
            message.from,
            new SwarmError(
              "rejected",
              "CONGESTED",
              "too many inbound calls",
              true,
            ),
          );
          return;
        }

        const timeout =
          message.timeout === undefined
            ? this.maxInboundTimeout
            : Math.min(message.timeout, this.maxInboundTimeout);

        const controller = new AbortController();

        this.inbound.set(message.id, controller);

        Promise.resolve()
          .then(() =>
            this.provider.invoke(
              message.service,
              message.method,
              message.args,
              timeout,
              message.ttl,
              this,
              message.target,
              controller.signal,
              startedAt,
            ),
          )
          .then(
            (value) => {
              if (this.inbound.delete(message.id)) {
                this.sendReply(message.id, message.from, value);
              }
            },
            (error: unknown) => {
              if (this.inbound.delete(message.id)) {
                if (error instanceof SwarmError && error.kind === "timeout") {
                  controller.abort(error);
                }

                this.sendFailure(message.id, message.from, error);
              }
            },
          );
        return;
      }

      case "cancel":
        if (
          this.peer !== undefined &&
          message.from === this.peer &&
          message.to === this.link.nodeId
        ) {
          const controller = this.inbound.get(message.id);

          if (controller !== undefined) {
            this.inbound.delete(message.id);
            controller.abort(
              message.code === "TIMEOUT"
                ? new SwarmError("timeout", "TIMEOUT", "call timed out")
                : new SwarmError(
                    "cancelled",
                    "CANCELLED",
                    "call was cancelled",
                  ),
            );
          }
        }
        return;

      case "reply":
        if (
          this.peer !== undefined &&
          message.from === this.peer &&
          message.to === this.link.nodeId
        ) {
          this.pending.settle(message.id, message.value);
        }
        return;

      case "error":
        if (
          this.peer !== undefined &&
          message.from === this.peer &&
          message.to === this.link.nodeId
        ) {
          this.pending.reject(
            message.id,
            new SwarmError(
              message.kind,
              message.code,
              message.message,
              message.retriable,
            ),
          );
        }
        return;

      case "pubs":
        if (this.peer !== undefined) {
          for (const item of message.items) {
            if (item.from === this.peer && item.origin !== this.link.nodeId) {
              this.provider.publish(
                item.topic,
                item.data,
                item.origin,
                item.from,
                item.id,
                item.ttl,
              );
            }
          }
        }
        return;

      case "ping":
        if (this.peer !== undefined && message.from === this.peer) {
          try {
            this.transmit(() =>
              this.link.send(frame({ t: "pong", from: this.link.nodeId })),
            );
          } catch {
            // The pong is best-effort; the link health tracks the failure.
          }
        }
        return;

      case "pong":
        if (
          this.peer !== undefined &&
          message.from === this.peer &&
          this.pingAt !== undefined
        ) {
          const sample = Date.now() - this.pingAt;

          this.rtt =
            this.rtt === undefined ? sample : (this.rtt * 3 + sample) / 4;

          this.pingAt = undefined;
        }
        return;

      case "peers":
        if (this.peer !== undefined && message.from === this.peer) {
          this.events.emit("peers", message.members);
        }
        return;

      case "peersGone":
        if (this.peer !== undefined && message.from === this.peer) {
          this.events.emit("peersGone", message.ids);
        }
        return;

      case "bye":
        if (this.peer !== undefined && message.from === this.peer) {
          this.events.emit("bye");
          this.close("bye", "peer said goodbye");
        }
        return;
    }
  };

  constructor(link: Link, config: NodeLinkConfig) {
    this.onError = config.onError !== undefined ? config.onError : rethrowAsync;
    this.epoch = config.epoch;
    this.registry = config.registry;
    this.link = link;
    this.provider = config.provider;
    this.startup = config.startup;
    this.secret = config.secret;
    this.cluster = config.cluster;
    this.passive = config.passive;
    this.heartbeatInterval = config.heartbeatInterval;
    this.heartbeatTimeout = config.heartbeatTimeout;
    this.handshakeTimeout =
      config.handshakeTimeout !== undefined
        ? config.handshakeTimeout
        : defaultHandshakeTimeout;
    this.maxInflight = config.maxInflight;
    this.maxInbound = config.maxInbound;
    this.maxInboundTimeout =
      config.maxInboundTimeout !== undefined
        ? config.maxInboundTimeout
        : defaultMaxInboundTimeout;

    this.unsubscribes = [
      link.events.on("envelope", this.onEnvelope),
      link.events.on("drop", (error) => this.events.emit("drop", error)),
      link.events.on("close", () => {
        this.dispose("link is closed", "error", "CLOSED");
      }),
    ];

    this.handshakeTimer = setTimeout(() => {
      this.handshakeTimer = undefined;

      if (this.peer === undefined) {
        this.dispose(
          "link handshake is timed out",
          "timeout",
          "HANDSHAKE_TIMEOUT",
        );
        this.link.close();
      }
    }, this.handshakeTimeout);
  }

  get peerId() {
    return this.peer;
  }

  ready() {
    if (this.peer !== undefined) {
      return Promise.resolve();
    }

    if (!this.epoch.live) {
      return Promise.reject(this.closeError());
    }

    return new Promise<void>((resolve, reject) => {
      const unsubscribes = [
        this.events.on("open", () => {
          for (const unsubscribe of unsubscribes) {
            unsubscribe();
          }

          resolve();
        }),
        this.events.on("close", () => {
          for (const unsubscribe of unsubscribes) {
            unsubscribe();
          }

          reject(this.closeError());
        }),
      ];
    });
  }

  get closeReason() {
    return this.reason;
  }

  get closeCode() {
    return this.reasonCode;
  }

  get closeMessage() {
    return this.reasonMessage;
  }

  get latency() {
    return this.rtt;
  }

  get transport() {
    return this.link.transport;
  }

  get local() {
    return this.link.local;
  }

  get pendingCalls() {
    return this.pending.size;
  }

  get inboundCalls() {
    return this.inbound.size;
  }

  drainInbound() {
    for (const controller of this.inbound.values()) {
      controller.abort();
    }
  }

  hello() {
    this.transmit(() =>
      this.link.hello(
        this.startup,
        this.token(),
        this.cluster,
        this.passive === false ? undefined : this.passive,
      ),
    );
  }

  notify(frame: Frame) {
    this.sync(() => this.link.send(frame), frame.durable);
  }

  forget(instance: Instance) {
    if (!this.epoch.live) {
      return;
    }

    this.registry.retract(this, instance.service, instance.nodeId);
  }

  lookup(service: string) {
    return this.registry.from(this, service);
  }

  instances() {
    return this.registry.from(this);
  }

  has(service: string, nodeId?: string) {
    return this.registry
      .from(this, service)
      .some((item) => (nodeId === undefined ? true : item.nodeId === nodeId));
  }

  owned(service: string, nodeId?: string) {
    return this.registry
      .from(this, service)
      .some(
        (item) =>
          item.meta.phase === "owner" &&
          (nodeId === undefined || item.nodeId === nodeId),
      );
  }

  watch(handler: WatchHandler): () => void;
  watch(service: string, handler: WatchHandler): () => void;
  watch(service: string | WatchHandler, handler?: WatchHandler) {
    if (typeof service === "function") {
      return this.registry.watchSource(this, service);
    }

    if (handler === undefined) {
      throw new SwarmError("rejected", "REJECTED", "watch handler is required");
    }

    return this.registry.watchSource(this, service, handler);
  }

  call(
    to: string,
    service: string,
    method: string,
    args: unknown[],
    timeout: number,
    ttl?: number,
    target?: string,
    signal?: AbortSignal,
  ) {
    if (!this.epoch.live) {
      return Promise.reject(
        new SwarmError("failed", "CLOSED", "link is closed", true),
      );
    }

    if (
      this.maxInflight !== undefined &&
      this.pending.size >= this.maxInflight
    ) {
      return Promise.reject(
        new SwarmError(
          "rejected",
          "CONGESTED",
          "too many in-flight calls",
          true,
        ),
      );
    }

    return this.pending.call(
      (id) => {
        this.transmit(() =>
          this.link.call(id, to, service, method, args, timeout, ttl, target),
        );

        return (code?: ErrorCode) => this.sendCancel(id, to, code);
      },
      timeout,
      () =>
        new SwarmError(
          "timeout",
          "TIMEOUT",
          `call timed out: ${service}.${method}`,
        ),
      (cause) =>
        cause instanceof Error && cause.name === "DataCloneError"
          ? new SwarmError(
              "failed",
              "CLONE_FAILED",
              "arguments are not cloneable",
              false,
            )
          : cause instanceof SwarmError
            ? cause
            : new SwarmError("failed", "CLOSED", messageOf(cause), true),
      signal,
    );
  }

  publish(frame: Frame) {
    if (this.peer === undefined && this.transport !== "port") {
      this.events.emit(
        "drop",
        new SwarmError(
          "failed",
          "PUB_DROPPED",
          "link has not authenticated",
          false,
        ),
      );
      return;
    }

    this.transmit(() => this.link.send(frame));
  }

  bye() {
    if (!this.epoch.live || this.peer === undefined) {
      return;
    }

    try {
      this.transmit(() =>
        this.link.send(frame({ t: "bye", from: this.link.nodeId })),
      );
    } catch {
      // The link is closed or congested; goodbye is best-effort.
    }
  }

  close(reason: LinkCloseReason = "close", message = "node is closed") {
    this.dispose(message, reason);
    this.link.close();
  }

  private open(from: string, reply: boolean) {
    if (!this.epoch.live || !this.connect(from)) {
      return;
    }

    if (this.opened) {
      return;
    }

    try {
      if (reply) {
        this.transmit(() =>
          this.link.accept(
            this.startup,
            this.token(),
            this.cluster,
            this.passive === false ? undefined : this.passive,
          ),
        );
      }

      this.announce();
    } catch (err) {
      this.dispose(messageOf(err), "error", "HANDSHAKE_FAILED");
      this.link.close();
      return;
    }

    if (!this.epoch.live) {
      return;
    }

    this.opened = true;

    if (this.handshakeTimer !== undefined) {
      clearTimeout(this.handshakeTimer);
      this.handshakeTimer = undefined;
    }

    this.lastSeen = Date.now();

    if (this.heartbeat === undefined) {
      this.heartbeat = setInterval(() => this.beat(), this.heartbeatInterval);
    }

    this.events.emit("open", from);
  }

  private beat() {
    if (this.lastSeen + this.heartbeatTimeout < Date.now()) {
      this.dispose("link is timed out", "timeout", "HEARTBEAT_TIMEOUT");
      this.link.close();
      return;
    }

    if (this.pingAt !== undefined) {
      if (Date.now() - this.pingAt < this.heartbeatInterval) {
        return;
      }

      this.pingAt = undefined;
    }

    this.pingAt = Date.now();

    try {
      this.transmit(() =>
        this.link.send(frame({ t: "ping", from: this.link.nodeId })),
      );
    } catch {
      this.pingAt = undefined;
    }
  }

  private acceptCluster(cluster: string) {
    if (cluster === this.cluster) {
      return true;
    }

    this.dispose(
      `peer belongs to cluster ${cluster}`,
      "error",
      "CLUSTER_MISMATCH",
    );
    this.link.close();

    return false;
  }

  private authenticate(from: string, token: string, reply: boolean) {
    if (!this.epoch.live || this.reject(from, token)) {
      return;
    }

    this.open(from, reply);
  }

  private token() {
    return signToken(this.secret, this.link.nodeId);
  }

  private handshake(
    message: Extract<Envelope, { t: "hello" | "accept" }>,
    reply: boolean,
  ) {
    if (!this.negotiate(message.version)) {
      return;
    }

    this.peerStartup = message.startup;
    this.peerCluster = message.cluster;
    this.peerPassive = message.passive;

    if (!this.acceptCluster(message.cluster)) {
      return;
    }

    this.authenticate(message.from, message.token, reply);
  }

  private negotiate(version: number) {
    if (Math.floor(version / 100) === Math.floor(protocolVersion / 100)) {
      return true;
    }

    this.dispose(
      `protocol version ${version} is incompatible with ${protocolVersion}`,
      "error",
      "VERSION_MISMATCH",
    );
    this.link.close();

    return false;
  }

  private reject(from: string, token: string) {
    if (verifyToken(token, this.secret, from)) {
      return false;
    }

    this.dispose("link signature is invalid", "error", "SIGNATURE_INVALID");
    this.link.close();

    return true;
  }

  private announce() {
    if (this.peerPassive === "leaf") {
      return;
    }

    const items: UpEnvelope[] = [];

    for (const instance of this.provider.registrations()) {
      if (instance.nodeId !== this.peer) {
        items.push(upChange(instance));
      }
    }

    const { chunks, dropped } = chunk(
      items,
      changesFrame,
      envelopeLimit(this.link.transport),
    );

    for (const { error } of dropped) {
      this.events.emit("drop", error);
    }

    for (const { frame } of chunks) {
      this.notify(frame);
    }
  }

  private connect(nodeId: string) {
    if (nodeId === this.link.nodeId) {
      try {
        this.transmit(() =>
          this.link.accept(
            this.startup,
            this.token(),
            this.cluster,
            this.passive === false ? undefined : this.passive,
          ),
        );
      } catch {
        // best effort: the initiator detects the self-connect from accept
      }

      this.dispose("link connects to itself", "error", "HANDSHAKE_REJECTED");
      this.link.close();

      return false;
    }

    if (this.peer !== undefined) {
      if (this.peer === nodeId) {
        return true;
      }

      this.dispose("link is closed", "error");
      this.link.close();

      return false;
    }

    this.peer = nodeId;

    return true;
  }

  private get sendCloseCode(): ErrorCode {
    return this.opened ? "CLOSED" : "HANDSHAKE_FAILED";
  }

  private transmit(update: () => void) {
    try {
      update();
      this.failures = 0;
    } catch (err) {
      if (isRetriable(err) && !isCongestion(err)) {
        this.failures += 1;

        if (this.failures >= maxSendFailures) {
          this.dispose("link is not writable", "error", this.sendCloseCode);
          this.link.close();
        }
      }

      throw err;
    }
  }

  private sync(update: () => void, durable = false) {
    if (!this.epoch.live) {
      return;
    }

    try {
      this.transmit(update);
    } catch (err) {
      if (isDataFailure(err)) {
        this.events.emit(
          "drop",
          err instanceof SwarmError
            ? err
            : new SwarmError(
                "failed",
                "CLONE_FAILED",
                "frame is not cloneable",
                false,
              ),
        );
        return;
      }

      if (isCongestion(err) && this.opened) {
        this.events.emit("drop", err);

        if (durable) {
          this.dispose("link is congested", "error", "CONGESTED");
          this.link.close();
        }
        return;
      }

      this.dispose("link is not writable", "error", this.sendCloseCode);
      this.link.close();
    }
  }

  private sendReply(id: string, to: string, value: unknown) {
    try {
      this.transmit(() => this.link.reply(id, to, value));
    } catch (err) {
      if (isRetriable(err)) {
        return;
      }

      try {
        this.transmit(() =>
          this.link.fail(
            id,
            to,
            new SwarmError(
              "failed",
              "CLONE_FAILED",
              "reply is not cloneable",
              false,
            ),
          ),
        );
      } catch {
        // The reply cannot be encoded or sent; the caller times out.
      }
    }
  }

  private sendFailure(id: string, to: string, error: unknown) {
    try {
      this.transmit(() => this.link.fail(id, to, error));
    } catch {
      // Delivering the failure is best-effort; the caller times out.
    }
  }

  private sendCancel(id: string, to: string, code?: ErrorCode) {
    try {
      this.transmit(() => this.link.cancel(id, to, code));
    } catch {
      // The peer detects the abandoned call by its own timeout.
    }
  }

  private dispose(
    message: string,
    reason: LinkCloseReason = "close",
    code: ErrorCode = "CLOSED",
  ) {
    if (this.epoch.ended) {
      return;
    }

    this.epoch.abort();
    this.reason = reason;
    this.reasonCode = code;
    this.reasonMessage = message;

    if (this.handshakeTimer !== undefined) {
      clearTimeout(this.handshakeTimer);
      this.handshakeTimer = undefined;
    }

    if (this.heartbeat !== undefined) {
      clearInterval(this.heartbeat);
      this.heartbeat = undefined;
    }

    this.pending.clear(() => new SwarmError("failed", code, message, false));

    for (const controller of this.inbound.values()) {
      controller.abort(new SwarmError("failed", code, message, false));
    }

    this.inbound.clear();

    for (const unsubscribe of this.unsubscribes) {
      unsubscribe();
    }

    this.events.emit("close");
    this.registry.forget(this);
  }

  private closeError() {
    const kind =
      this.reason === "timeout"
        ? "timeout"
        : this.reasonCode === "HANDSHAKE_REJECTED"
          ? "rejected"
          : "failed";

    return new SwarmError(kind, this.reasonCode, this.reasonMessage);
  }
}
