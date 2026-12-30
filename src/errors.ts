/*
 * errors.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

export const errorKinds = Object.freeze([
  "not-found",
  "timeout",
  "rejected",
  "failed",
  "cancelled",
] as const);

export const errorCodes = Object.freeze([
  "FAILED",
  "CANCELLED",
  "CLOSED",
  "CLONE_FAILED",
  "CLUSTER_MISMATCH",
  "CONGESTED",
  "DUPLICATE_CALL",
  "ENVELOPE_INVALID",
  "FORBIDDEN",
  "FRAME_DROPPED",
  "HANDSHAKE_FAILED",
  "HANDSHAKE_REJECTED",
  "HANDSHAKE_TIMEOUT",
  "HEARTBEAT_TIMEOUT",
  "INVALID_HOPS",
  "INVALID_TIMEOUT",
  "MULTICAST_UNAVAILABLE",
  "NOT_FOUND",
  "NOT_OWNER",
  "PUB_DROPPED",
  "REJECTED",
  "SERVICE_DUPLICATE",
  "SETUP_FAILED",
  "SIGNATURE_INVALID",
  "STATEFUL_ON_LEAF",
  "TIMEOUT",
  "VERSION_MISMATCH",
] as const);

export type ErrorKind = (typeof errorKinds)[number];
export type ErrorCode = (typeof errorCodes)[number];

export class SwarmError extends Error {
  readonly kind: ErrorKind;
  readonly code: ErrorCode;
  readonly retriable: boolean;

  constructor(
    kind: ErrorKind,
    code: ErrorCode,
    message: string,
    retriable = false,
    cause?: unknown,
  ) {
    super(message, cause === undefined ? undefined : { cause });
    this.name = "SwarmError";
    this.kind = kind;
    this.code = code;
    this.retriable = retriable;
  }
}

export function messageOf(error: unknown) {
  return error instanceof Error ? error.message : String(error);
}

export function isRetriable(error: unknown) {
  return error instanceof SwarmError && error.retriable;
}

export function toSwarmError(
  error: unknown,
  code: ErrorCode,
  kind: ErrorKind = "failed",
) {
  if (error instanceof SwarmError) {
    return error;
  }

  return new SwarmError(kind, code, messageOf(error), false, error);
}

export function cancelled(message = "cancelled") {
  return new SwarmError("cancelled", "CANCELLED", message);
}
