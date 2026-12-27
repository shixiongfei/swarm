/*
 * pubsub.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { chunk, envelopeLimit } from "./chunk.ts";
import { SwarmError } from "./errors.ts";
import { congestedError } from "./nodelink.ts";
import { pubsFrame } from "./frame.ts";
import { maxHopsLimit } from "./router.ts";
import type { PubEnvelope } from "./envelope.ts";
import type { NodeLink } from "./nodelink.ts";
import type { Epoch } from "./epoch.ts";

const maxSeenPubs = 1024;

export type PubSubOptions = {
  nodeId: string;
  maxHops: number;
  links: () => NodeLink[];
  local: (topic: string, data: unknown, origin: string) => void;
  drop: (error: SwarmError) => void;
  epoch: Epoch;
};

type QueuedPub = { skip: string | undefined; item: PubEnvelope };

export class PubSub {
  private readonly nodeId: string;
  private readonly maxHops: number;
  private readonly links: PubSubOptions["links"];
  private readonly local: PubSubOptions["local"];
  private readonly drop: PubSubOptions["drop"];
  private readonly epoch: Epoch;
  private readonly seen = new Map<string, number>();
  private nextSeq = 1;
  private queue: QueuedPub[] = [];
  private scheduled = false;

  constructor(options: PubSubOptions) {
    this.nodeId = options.nodeId;
    this.maxHops = options.maxHops;
    this.links = options.links;
    this.local = options.local;
    this.drop = options.drop;
    this.epoch = options.epoch;

    this.epoch.signal.addEventListener("abort", () => this.teardown(), {
      once: true,
    });
  }

  publish(
    topic: string,
    data: unknown,
    origin?: string,
    from?: string,
    seq?: number,
    ttl?: number,
  ): boolean {
    if (!this.epoch.live) {
      return false;
    }

    const source = origin ?? this.nodeId;
    const pubSeq = seq ?? this.nextSeq++;
    const remaining = Math.min(ttl ?? this.maxHops, maxHopsLimit);

    if (
      !Number.isInteger(pubSeq) ||
      pubSeq < 1 ||
      !Number.isInteger(remaining) ||
      remaining < 0
    ) {
      this.reportDrop(
        new SwarmError(
          "failed",
          "PUB_DROPPED",
          !Number.isInteger(pubSeq) || pubSeq < 1
            ? "invalid seq"
            : "invalid ttl",
          false,
        ),
      );
      return false;
    }

    if (pubSeq <= (this.seen.get(source) ?? 0)) {
      return false;
    }

    if (
      from === undefined &&
      !this.links().every((link) => link.acceptsPub())
    ) {
      this.reportDrop(congestedError());
      return false;
    }

    this.seen.delete(source);
    this.seen.set(source, pubSeq);

    if (this.seen.size > maxSeenPubs) {
      const oldest = this.seen.keys().next().value;

      if (oldest !== undefined) {
        this.seen.delete(oldest);
      }
    }

    if (remaining > 0) {
      this.queue.push({
        skip: from,
        item: {
          t: "pub",
          from: this.nodeId,
          origin: source,
          topic,
          seq: pubSeq,
          ttl: remaining - 1,
          data,
        },
      });

      if (!this.scheduled) {
        this.scheduled = true;
        queueMicrotask(() => this.flush());
      }
    }

    this.local(topic, data, source);

    return true;
  }

  close() {
    this.epoch.abort();
  }

  private teardown() {
    this.seen.clear();
    this.queue.length = 0;
  }

  private flush() {
    this.scheduled = false;

    if (this.queue.length === 0) {
      return;
    }

    const queue = this.queue;
    this.queue = [];

    const links = this.links();
    const limit = links.reduce(
      (current, nodeLink) =>
        Math.min(current, envelopeLimit(nodeLink.transport)),
      Infinity,
    );

    const { chunks, dropped } = chunk(
      queue,
      (batch) => pubsFrame(batch.map((queued) => queued.item)),
      limit,
    );

    for (const { error } of dropped) {
      this.reportDrop(error);
    }

    for (const batch of chunks) {
      for (const nodeLink of links) {
        const queued = batch.items.filter(
          (item) => item.skip === undefined || item.skip !== nodeLink.peerId,
        );

        if (queued.length === 0) {
          continue;
        }

        try {
          nodeLink.publish(
            queued.length === batch.items.length
              ? batch.frame
              : pubsFrame(queued.map((item) => item.item)),
          );
        } catch (err) {
          this.reportDrop(err);
        }
      }
    }
  }

  private reportDrop(error: unknown) {
    const message =
      error instanceof Error && error.name === "DataCloneError"
        ? "data is not cloneable"
        : error instanceof Error
          ? error.message
          : "publish failed";

    this.drop(new SwarmError("failed", "PUB_DROPPED", message, false));
  }
}
