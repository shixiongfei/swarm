/*
 * linkws.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { Link } from "./link.ts";
import { SwarmError } from "./errors.ts";
import { decode, maxEnvelopeSize } from "./codec.ts";
import type { Frame } from "./frame.ts";
import type { Epoch } from "./epoch.ts";

const maxBufferedBytes = maxEnvelopeSize * 2;
const drainPollInterval = 10;

function toBytes(data: unknown): Uint8Array | undefined {
  if (data instanceof ArrayBuffer) {
    return new Uint8Array(data);
  }

  if (Array.isArray(data)) {
    const length = data.reduce(
      (total, chunk) => total + (chunk as Uint8Array).byteLength,
      0,
    );

    const merged = new Uint8Array(length);
    let offset = 0;

    for (const chunk of data as Uint8Array[]) {
      merged.set(chunk, offset);
      offset += chunk.byteLength;
    }

    return merged;
  }

  if (data instanceof Uint8Array) {
    return data;
  }

  return undefined;
}

export class LinkWs extends Link {
  readonly transport = "websocket";
  readonly local: boolean;
  private readonly socket: WebSocket;
  private readonly epoch: Epoch;
  private drainTimer: ReturnType<typeof setTimeout> | undefined;
  private drainBytes = 0;

  private readonly onMessage = (event: unknown) => {
    if (!this.epoch.live) {
      return;
    }

    const data = toBytes((event as { data?: unknown }).data);

    if (data === undefined) {
      this.drop("frame is not binary");
      return;
    }

    const message = decode(data);

    if (message !== undefined) {
      this.events.emit("envelope", message);
    } else {
      this.drop("frame could not be decoded");
    }
  };

  private readonly onError = () => {
    this.close();
    this.events.emit("close");
  };

  private readonly onClose = () => {
    this.close();
    this.events.emit("close");
  };

  constructor(
    socket: WebSocket,
    nodeId: string,
    epoch: Epoch,
    local: boolean,
    onError?: (error: unknown) => void,
  ) {
    super(nodeId, onError);

    this.epoch = epoch;
    this.socket = socket;
    this.local = local;
    this.socket.binaryType = "arraybuffer";

    socket.addEventListener("message", this.onMessage);
    socket.addEventListener("error", this.onError);
    socket.addEventListener("close", this.onClose);
  }

  get writable() {
    return this.epoch.live && this.socket.bufferedAmount < maxBufferedBytes;
  }

  send(frame: Frame) {
    if (!this.epoch.live) {
      return false;
    }

    const payload = frame.bytes();

    if (payload.byteLength > maxEnvelopeSize) {
      throw new SwarmError(
        "failed",
        "ENVELOPE_INVALID",
        "envelope is too large",
        false,
      );
    }

    if (this.socket.bufferedAmount + payload.byteLength > maxBufferedBytes) {
      this.watchDrain(payload.byteLength);
      return false;
    }

    this.socket.send(payload as Uint8Array<ArrayBuffer>);

    if (this.socket.bufferedAmount >= maxBufferedBytes) {
      this.watchDrain(0);
    }

    return true;
  }

  private watchDrain(needed: number) {
    if (needed > this.drainBytes) {
      this.drainBytes = needed;
    }

    if (this.drainTimer !== undefined) {
      return;
    }

    this.drainTimer = setTimeout(() => {
      this.drainTimer = undefined;

      if (!this.epoch.live) {
        return;
      }

      if (this.socket.bufferedAmount + this.drainBytes >= maxBufferedBytes) {
        this.watchDrain(this.drainBytes);
        return;
      }

      this.drainBytes = 0;
      this.events.emit("drain");
    }, drainPollInterval);
  }

  close() {
    if (this.epoch.ended) {
      return;
    }

    this.epoch.abort();

    if (this.drainTimer !== undefined) {
      clearTimeout(this.drainTimer);
      this.drainTimer = undefined;
    }

    this.socket.removeEventListener("message", this.onMessage);
    this.socket.removeEventListener("error", this.onError);
    this.socket.removeEventListener("close", this.onClose);
    this.socket.close();
  }
}
