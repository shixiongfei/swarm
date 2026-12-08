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

import { deepFreeze } from "./object.ts";

export const errorKinds = deepFreeze([
  "not-found",
  "timeout",
  "rejected",
  "failed",
  "cancelled",
] as const);

export const errorCodes = deepFreeze([
  "APP_CLOSED",
  "FAILED",
  "CANCELLED",
  "CLOSED",
  "CLONE_FAILED",
  "CLUSTER_MISMATCH",
  "CONGESTED",
  "DUPLICATE_CALL",
  "ENVELOPE_INVALID",
  "FORBIDDEN",
  "FOLLOW_ON_LEAF",
  "FRAME_DROPPED",
  "HANDSHAKE_FAILED",
  "HANDSHAKE_REJECTED",
  "HANDSHAKE_TIMEOUT",
  "HEARTBEAT_TIMEOUT",
  "INVALID_HOPS",
  "INVALID_TIMEOUT",
  "MULTICAST_UNAVAILABLE",
  "NO_STATE",
  "NOT_FOUND",
  "NOT_OWNER",
  "PUB_DROPPED",
  "REJECTED",
  "RESERVED_ACTION",
  "SERVICE_ATTACHED",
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

  return new SwarmError(
    kind,
    code,
    error instanceof Error ? error.message : String(error),
    false,
    error,
  );
}
