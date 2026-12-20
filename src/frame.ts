/*
 * frame.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { encode } from "./codec.ts";
import type {
  Change,
  DownEnvelope,
  Envelope,
  PeerEntry,
  PubEnvelope,
  UpEnvelope,
} from "./envelope.ts";
import type { Instance } from "./registry.ts";

export type Frame = {
  readonly message: Envelope;
  readonly durable: boolean;
  bytes(): Uint8Array;
};

export const frameHeaderSize = 4;

export function frameLength(bytes: Uint8Array, offset = 0) {
  return (
    ((bytes[offset] << 24) |
      (bytes[offset + 1] << 16) |
      (bytes[offset + 2] << 8) |
      bytes[offset + 3]) >>>
    0
  );
}

export function frame(message: Envelope, durable = false) {
  let payload: Uint8Array | undefined;

  return {
    message,
    durable,
    bytes() {
      payload ??= encode(message);

      return payload;
    },
  };
}

export function changeFrame(type: "up", instance: Instance): UpEnvelope;
export function changeFrame(type: "down", instance: Instance): DownEnvelope;
export function changeFrame(type: "up" | "down", instance: Instance): Change;
export function changeFrame(type: "up" | "down", instance: Instance): Change {
  const { nodeId, service, meta } = instance;

  return { t: type, from: nodeId, service, meta };
}

export function changesFrame(items: Change[]) {
  return frame({ t: "changes", items }, true);
}

export function peersFrame(from: string, members: PeerEntry[]) {
  return frame({ t: "peers", from, members });
}

export function peersGoneFrame(from: string, ids: string[]) {
  return frame({ t: "peersGone", from, ids });
}

export function pubsFrame(items: PubEnvelope[]) {
  return frame({ t: "pubs", items });
}
