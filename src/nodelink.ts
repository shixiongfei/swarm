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
import { isRetriable, messageOf, SwarmError, toSwarmError } from "./errors.ts";
import { rethrowAsync } from "./events.ts";
import { protocolVersion } from "./envelope.ts";
import { PendingCalls } from "./pending.ts";
import { signToken, verifyToken } from "./token.ts";
import { changeFrame, changesFrame, frame } from "./frame.ts";
import { chunk, envelopeLimit, maxChunkItems } from "./chunk.ts";
import { maxEnvelopeSize } from "./codec.ts";
import type { ErrorCode } from "./errors.ts";
import type { Frame } from "./frame.ts";
import type { Link } from "./link.ts";
import type { Change, Envelope, PassiveMode, PeerEntry } from "./envelope.ts";
import type { Instance, Registry } from "./registry.ts";
import type { Epoch } from "./epoch.ts";

type NodeLinkEvents = {
  open: (peerId: string) => void;
  peers: (members: PeerEntry[]) => void;
  peersGone: (ids: string[]) => void;
  alive: () => void;
  down: (instance: Instance, direct: boolean) => void;
  bye: () => void;
  drop: (error: SwarmError) => void;
  close: () => void;
};

const defaultMaxInboundTimeout = 60000;
const maxSendFailures = 3;
const maxPubQueueBytes = maxEnvelopeSize * 2;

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

function changeKey(service: string, from: string) {
  return `${service.length}:${service}${from}`;
}

export function congestedError() {
  return new SwarmError("failed", "CONGESTED", "link is congested", true);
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
    seq: number,
    ttl: number,
  ): void;
}

export type NodeLinkConfig = {
  provider: Provider;
  inbound: boolean;
  managed: boolean;
  addr?: string;
  startup: number;
  secret: string;
  cluster: string;
  passive: false | PassiveMode;
  heartbeatInterval: number;
  heartbeatTimeout: number;
  handshakeTimeout: number;
  maxInflight?: number;
  maxInbound?: number;
  maxInboundTimeout?: number;
  epoch: Epoch;
  registry: Registry;
  onError?: (error: unknown) => void;
};

export class NodeLink {
  readonly events = eventlite<NodeLinkEvents>({
    allowDuplicate: true,
    isolate: { onError: (error) => this.onError(error) },
  });
  readonly secret: string;
  readonly cluster: string;
  readonly passive: false | PassiveMode;
  readonly inbound: boolean;
  readonly managed: boolean;
  readonly addr?: string;

  private readonly onError: (error: unknown) => void;

  private readonly epoch: Epoch;
  private readonly registry: Registry;
  private readonly pending = new PendingCalls();
  private readonly inboundControllers = new Map<string, AbortController>();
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
  private adoptedState = false;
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
  private readonly outbox = new Map<string, Change>();
  private readonly controlQueue: Frame[] = [];
  private controlHead = 0;
  private readonly pubQueue: Frame[] = [];
  private pubHead = 0;
  private pubBytes = 0;
  private flushScheduled = false;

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

        if (this.inboundControllers.has(message.id)) {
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
          this.inboundControllers.size >= this.maxInbound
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

        this.inboundControllers.set(message.id, controller);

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
              if (this.inboundControllers.delete(message.id)) {
                this.sendReply(message.id, message.from, value);
              }
            },
            (error: unknown) => {
              if (this.inboundControllers.delete(message.id)) {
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
          const controller = this.inboundControllers.get(message.id);

          if (controller !== undefined) {
            this.inboundControllers.delete(message.id);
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
                item.seq,
                item.ttl,
              );
            }
          }
        }
        return;

      case "ping":
        if (this.peer !== undefined && message.from === this.peer) {
          this.events.emit("alive");

          try {
            this.write(() =>
              this.link.send(frame({ t: "pong", from: this.link.nodeId })),
            );
          } catch {
            // The pong is best-effort; the link health tracks the failure.
          }
        }
        return;

      case "pong":
        if (this.peer !== undefined && message.from === this.peer) {
          this.events.emit("alive");

          if (this.pingAt !== undefined) {
            const sample = Date.now() - this.pingAt;

            this.rtt =
              this.rtt === undefined ? sample : (this.rtt * 3 + sample) / 4;

            this.pingAt = undefined;
          }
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
    this.onError = config.onError ?? rethrowAsync;
    this.epoch = config.epoch;
    this.registry = config.registry;
    this.link = link;
    this.provider = config.provider;
    this.startup = config.startup;
    this.secret = config.secret;
    this.cluster = config.cluster;
    this.passive = config.passive;
    this.inbound = config.inbound;
    this.managed = config.managed;
    this.addr = config.addr;
    this.heartbeatInterval = config.heartbeatInterval;
    this.heartbeatTimeout = config.heartbeatTimeout;
    this.handshakeTimeout = config.handshakeTimeout;
    this.maxInflight = config.maxInflight;
    this.maxInbound = config.maxInbound;
    this.maxInboundTimeout =
      config.maxInboundTimeout !== undefined
        ? config.maxInboundTimeout
        : defaultMaxInboundTimeout;

    this.unsubscribes = [
      link.events.on("envelope", this.onEnvelope),
      link.events.on("drop", (error) => this.events.emit("drop", error)),
      link.events.on("drain", () => this.flush()),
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

  get adopted() {
    return this.adoptedState;
  }

  adopt() {
    this.adoptedState = true;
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
    return this.inboundControllers.size;
  }

  get outboxSize() {
    return this.outbox.size;
  }

  get pendingSize() {
    return (
      this.outbox.size +
      (this.controlQueue.length - this.controlHead) +
      (this.pubQueue.length - this.pubHead)
    );
  }

  get pubQueueBytes() {
    return this.pubBytes;
  }

  drainInbound() {
    for (const controller of this.inboundControllers.values()) {
      controller.abort();
    }
  }

  hello() {
    if (!this.epoch.live) {
      return;
    }

    if (
      !this.write(() =>
        this.link.hello(
          this.startup,
          this.token(),
          this.cluster,
          this.passive === false ? undefined : this.passive,
        ),
      )
    ) {
      this.failHandshake();
      throw new SwarmError(
        "failed",
        "HANDSHAKE_FAILED",
        "link is not writable",
        false,
      );
    }
  }

  notify(frame: Frame) {
    if (!this.epoch.live) {
      return;
    }

    try {
      if (this.write(() => this.link.send(frame))) {
        return;
      }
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

      this.dispose("link is not writable", "error", this.sendCloseCode);
      this.link.close();
      return;
    }

    this.events.emit("drop", congestedError());
  }

  stage(change: Change) {
    if (
      !this.epoch.live ||
      this.peerPassive === "leaf" ||
      change.from === this.peer
    ) {
      return;
    }

    this.outbox.set(changeKey(change.service, change.from), change);
  }

  flush() {
    if (!this.epoch.live || !this.link.writable) {
      return;
    }

    this.flushControl();
    this.flushChanges();
    this.flushPubs();
  }

  private scheduleFlush() {
    if (this.flushScheduled) {
      return;
    }

    this.flushScheduled = true;
    queueMicrotask(() => {
      this.flushScheduled = false;
      this.flush();
    });
  }

  private stageControl(frame: Frame) {
    if (!this.epoch.live) {
      return;
    }

    this.controlQueue.push(frame);
    this.scheduleFlush();
  }

  acceptsPub() {
    return (
      this.epoch.live &&
      this.pubBytes < maxPubQueueBytes &&
      this.adoptedState
    );
  }

  private stagePub(frame: Frame) {
    if (!this.epoch.live) {
      return;
    }

    this.pubBytes += frame.bytes().byteLength;
    this.pubQueue.push(frame);
    this.scheduleFlush();
  }

  private flushControl() {
    while (this.link.writable && this.controlHead < this.controlQueue.length) {
      const staged = this.controlQueue[this.controlHead];

      try {
        if (!this.write(() => this.link.send(staged))) {
          return;
        }
      } catch (err) {
        if (!isDataFailure(err)) {
          this.dispose("link is not writable", "error", this.sendCloseCode);
          this.link.close();
          return;
        }

        this.controlHead += 1;
        this.events.emit("drop", this.asDropError(err));
        continue;
      }

      this.controlHead += 1;
    }

    this.compactControl();
  }

  private flushPubs() {
    while (this.link.writable && this.pubHead < this.pubQueue.length) {
      const staged = this.pubQueue[this.pubHead];

      try {
        if (!this.write(() => this.link.send(staged))) {
          return;
        }
      } catch (err) {
        if (!isDataFailure(err)) {
          this.dispose("link is not writable", "error", this.sendCloseCode);
          this.link.close();
          return;
        }

        this.pubBytes -= staged.bytes().byteLength;
        this.pubHead += 1;
        this.events.emit("drop", this.asDropError(err));
        continue;
      }

      this.pubBytes -= staged.bytes().byteLength;
      this.pubHead += 1;
    }

    this.compactPubs();
  }

  private asDropError(err: unknown) {
    return err instanceof SwarmError
      ? err
      : new SwarmError(
          "failed",
          "CLONE_FAILED",
          "frame is not cloneable",
          false,
        );
  }

  private compactControl() {
    if (
      this.controlHead > 0 &&
      this.controlHead * 2 >= this.controlQueue.length
    ) {
      this.controlQueue.splice(0, this.controlHead);
      this.controlHead = 0;
    }
  }

  private compactPubs() {
    if (this.pubHead > 0 && this.pubHead * 2 >= this.pubQueue.length) {
      this.pubQueue.splice(0, this.pubHead);
      this.pubHead = 0;
    }
  }

  flushChanges() {
    if (!this.epoch.live || this.outbox.size === 0) {
      return;
    }

    if (this.peerPassive === "leaf") {
      this.outbox.clear();
      return;
    }

    const limit = envelopeLimit(this.transport);

    while (this.link.writable) {
      if (!this.flushBatch(limit)) {
        return;
      }
    }
  }

  private flushBatch(limit: number) {
    const batch: Change[] = [];
    const entries = this.outbox.entries();

    while (batch.length < maxChunkItems) {
      const next = entries.next();

      if (next.done) {
        break;
      }

      const [, change] = next.value;

      if (this.has(change.service, change.from)) {
        this.removeChange(change);
        continue;
      }

      batch.push(change);
    }

    if (batch.length === 0) {
      return false;
    }

    const { chunks, dropped } = chunk(batch, changesFrame, limit);

    for (const { item, error } of dropped) {
      this.removeChange(item);
      this.events.emit("drop", error);
    }

    for (const part of chunks) {
      let accepted = false;

      try {
        accepted = this.write(() => this.link.send(part.frame));
      } catch (err) {
        if (!isDataFailure(err)) {
          if (this.epoch.live) {
            this.dispose("link is not writable", "error", this.sendCloseCode);
            this.link.close();
          }
          return false;
        }

        const error =
          err instanceof SwarmError
            ? err
            : new SwarmError(
                "failed",
                "CLONE_FAILED",
                "frame is not cloneable",
                false,
              );

        for (const item of part.items) {
          this.removeChange(item);
        }

        this.events.emit("drop", error);
        continue;
      }

      if (!accepted) {
        return false;
      }

      for (const item of part.items) {
        this.removeChange(item);
      }
    }

    return true;
  }

  forget(instance: Instance) {
    if (!this.epoch.live) {
      return;
    }

    this.registry.retract(this, instance.service, instance.nodeId);
  }

  instances(service?: string) {
    return this.registry.from(this, service);
  }

  has(service: string, nodeId: string) {
    return this.registry.knows(this, service, nodeId);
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
        const message: Extract<Envelope, { t: "call" }> = {
          t: "call",
          id,
          from: this.link.nodeId,
          to,
          service,
          method,
          args,
          timeout,
        };

        if (target !== undefined) {
          message.target = target;
        }

        if (ttl !== undefined) {
          message.ttl = ttl;
        }

        const callFrame = frame(message);

        if (!this.write(() => this.link.send(callFrame))) {
          this.stageControl(callFrame);
        }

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
    if (!this.epoch.live) {
      return false;
    }

    if (!this.adoptedState) {
      this.events.emit(
        "drop",
        new SwarmError(
          "failed",
          "PUB_DROPPED",
          "link has not authenticated",
          false,
        ),
      );
      return false;
    }

    if (!this.write(() => this.link.send(frame))) {
      this.stagePub(frame);
    }

    return true;
  }

  bye() {
    if (!this.epoch.live || !this.adoptedState) {
      return;
    }

    try {
      this.write(() =>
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
        if (
          !this.write(() =>
            this.link.accept(
              this.startup,
              this.token(),
              this.cluster,
              this.passive === false ? undefined : this.passive,
            ),
          )
        ) {
          this.failHandshake();
          return;
        }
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
    const pingFrame = frame({ t: "ping", from: this.link.nodeId });

    try {
      if (!this.write(() => this.link.send(pingFrame))) {
        this.stageControl(pingFrame);
      }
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

    for (const instance of this.provider.registrations()) {
      if (instance.nodeId !== this.peer) {
        this.stage(changeFrame("up", instance));
      }
    }

    this.flush();
  }

  private connect(nodeId: string) {
    if (nodeId === this.link.nodeId) {
      try {
        this.write(() =>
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

  private write(update: () => boolean) {
    try {
      const accepted = update();

      if (accepted) {
        this.failures = 0;
      }

      return accepted;
    } catch (err) {
      if (isRetriable(err)) {
        this.failures += 1;

        if (this.failures >= maxSendFailures) {
          this.dispose("link is not writable", "error", this.sendCloseCode);
          this.link.close();
        }
      }

      throw err;
    }
  }

  private failHandshake() {
    this.dispose("link is not writable", "error", "HANDSHAKE_FAILED");
    this.link.close();
  }

  private removeChange(change: Change) {
    const key = changeKey(change.service, change.from);

    if (this.outbox.get(key) === change) {
      this.outbox.delete(key);
    }
  }

  private sendReply(id: string, to: string, value: unknown) {
    const replyFrame = frame({
      t: "reply",
      id,
      from: this.link.nodeId,
      to,
      value,
    });

    try {
      if (!this.write(() => this.link.send(replyFrame))) {
        this.stageControl(replyFrame);
      }
    } catch (err) {
      if (isRetriable(err)) {
        return;
      }

      this.sendFailure(
        id,
        to,
        new SwarmError(
          "failed",
          "CLONE_FAILED",
          "reply is not cloneable",
          false,
        ),
      );
    }
  }

  private sendFailure(id: string, to: string, error: unknown) {
    const failure = toSwarmError(error, "FAILED");
    const failureFrame = frame({
      t: "error",
      id,
      from: this.link.nodeId,
      to,
      kind: failure.kind,
      code: failure.code,
      retriable: failure.retriable,
      message: failure.message,
    });

    try {
      if (!this.write(() => this.link.send(failureFrame))) {
        this.stageControl(failureFrame);
      }
    } catch {
      // Delivering the failure is best-effort; the caller times out.
    }
  }

  private sendCancel(id: string, to: string, code?: ErrorCode) {
    const message: Extract<Envelope, { t: "cancel" }> = {
      t: "cancel",
      id,
      from: this.link.nodeId,
      to,
    };

    if (code !== undefined) {
      message.code = code;
    }

    const cancelFrame = frame(message);

    try {
      if (!this.write(() => this.link.send(cancelFrame))) {
        this.stageControl(cancelFrame);
      }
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
    this.outbox.clear();
    this.controlQueue.length = 0;
    this.controlHead = 0;
    this.pubQueue.length = 0;
    this.pubHead = 0;
    this.pubBytes = 0;

    for (const controller of this.inboundControllers.values()) {
      controller.abort(new SwarmError("failed", code, message, false));
    }

    this.inboundControllers.clear();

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
