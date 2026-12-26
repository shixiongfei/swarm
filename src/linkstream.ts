/*
 * linkstream.ts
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
import { isLoopback } from "./address.ts";
import { frameHeaderSize, frameLength } from "./frame.ts";
import { decode, maxEnvelopeSize } from "./codec.ts";
import type { Socket } from "node:net";
import type { Frame } from "./frame.ts";
import type { Epoch } from "./epoch.ts";

const minBufferSize = 16;
const shrinkBufferSize = 64 * 1024;
const maxBufferSize = frameHeaderSize + maxEnvelopeSize;
const closeDrainTimeout = 100;

export class LinkStream extends Link {
  readonly transport = "socket";
  readonly local: boolean;
  private readonly socket: Socket;
  private buffer: Uint8Array = new Uint8Array(0);
  private head = 0;
  private tail = 0;
  private readonly epoch: Epoch;
  private flowing = true;

  private readonly onData = (chunk: Uint8Array) => {
    if (!this.epoch.live) {
      return;
    }

    let offset = 0;

    while (offset < chunk.byteLength) {
      const room = maxBufferSize - (this.tail - this.head);

      if (room <= 0) {
        this.abort();
        return;
      }

      const end = Math.min(offset + room, chunk.byteLength);

      if (!this.append(chunk.subarray(offset, end))) {
        this.abort();
        return;
      }

      offset = end;

      if (offset < chunk.byteLength) {
        this.drain();

        if (!this.epoch.live) {
          return;
        }
      }
    }

    this.drain();
  };

  private readonly onError = () => {
    this.abort();
  };

  private readonly onClose = () => {
    this.abort();
  };

  private readonly onDrain = () => {
    if (!this.epoch.live) {
      return;
    }

    this.flowing = true;
    this.events.emit("drain");
  };

  get writable() {
    return this.epoch.live && this.flowing;
  }

  constructor(
    socket: Socket,
    nodeId: string,
    epoch: Epoch,
    local?: boolean,
    onError?: (error: unknown) => void,
  ) {
    super(nodeId, onError);

    this.epoch = epoch;

    this.socket = socket;
    this.local = local ?? isLoopback(socket.remoteAddress);

    socket.setNoDelay(true);
    socket.on("data", this.onData);
    socket.on("error", this.onError);
    socket.on("close", this.onClose);
    socket.on("drain", this.onDrain);
  }

  send(frame: Frame) {
    if (!this.epoch.live || !this.flowing) {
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

    const p = payload.byteLength;
    const packet = new Uint8Array(frameHeaderSize + p);

    packet[0] = (p >>> 24) & 0xff;
    packet[1] = (p >>> 16) & 0xff;
    packet[2] = (p >>> 8) & 0xff;
    packet[3] = p & 0xff;
    packet.set(payload, frameHeaderSize);

    this.flowing = this.socket.write(packet) !== false;

    return true;
  }

  close() {
    if (this.epoch.ended) {
      return;
    }

    this.epoch.abort();
    this.buffer = new Uint8Array(0);
    this.head = 0;
    this.tail = 0;

    this.socket.off("data", this.onData);
    this.socket.off("error", this.onError);
    this.socket.off("close", this.onClose);
    this.socket.off("drain", this.onDrain);

    if (this.socket.destroyed) {
      return;
    }

    this.socket.once("error", () => this.socket.destroy());
    this.socket.end();

    const timer = setTimeout(() => this.socket.destroy(), closeDrainTimeout);

    this.socket.once("close", () => clearTimeout(timer));
  }

  private append(chunk: Uint8Array) {
    const pending = this.tail - this.head;
    const needed = pending + chunk.byteLength;

    if (needed > maxBufferSize) {
      return false;
    }

    if (needed > this.buffer.byteLength) {
      let capacity =
        this.buffer.byteLength === 0 ? minBufferSize : this.buffer.byteLength;

      while (capacity < needed) {
        capacity *= 2;
      }

      const buffer = new Uint8Array(Math.min(capacity, maxBufferSize));

      buffer.set(this.buffer.subarray(this.head, this.tail), 0);
      this.buffer = buffer;
      this.head = 0;
      this.tail = pending;
    } else if (this.tail + chunk.byteLength > this.buffer.byteLength) {
      this.buffer.copyWithin(0, this.head, this.tail);
      this.head = 0;
      this.tail = pending;
    }

    this.buffer.set(chunk, this.tail);
    this.tail += chunk.byteLength;

    return true;
  }

  private drain() {
    const buffer = this.buffer;
    let pendingFrame = false;

    while (this.tail - this.head >= frameHeaderSize) {
      const offset = this.head;
      const length = frameLength(buffer, offset);

      if (length > maxEnvelopeSize) {
        this.abort();
        return;
      }

      if (this.tail - offset < frameHeaderSize + length) {
        pendingFrame = true;
        break;
      }

      const start = offset + frameHeaderSize;
      const message = decode(buffer.subarray(start, start + length));

      this.head = start + length;

      if (message !== undefined) {
        this.events.emit("envelope", message);
      } else {
        this.drop("frame could not be decoded");
      }
    }

    if (this.head === this.tail) {
      this.head = 0;
      this.tail = 0;
    }

    if (!pendingFrame) {
      this.shrink();
    }
  }

  private shrink() {
    const pending = this.tail - this.head;

    if (
      this.buffer.byteLength < shrinkBufferSize ||
      pending > this.buffer.byteLength / 4
    ) {
      return;
    }

    let capacity = minBufferSize;

    while (capacity < pending) {
      capacity *= 2;
    }

    const buffer = new Uint8Array(capacity);

    buffer.set(this.buffer.subarray(this.head, this.tail), 0);
    this.buffer = buffer;
    this.head = 0;
    this.tail = pending;
  }

  private abort() {
    this.close();
    this.events.emit("close");
  }
}
