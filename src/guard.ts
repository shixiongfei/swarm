/*
 * guard.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { SwarmError } from "./errors.ts";
import type { CallContext } from "./local.ts";

export type Check<G extends readonly unknown[]> = (
  ctx: CallContext,
  ...args: G
) => boolean | string;

export type Guarded<P extends readonly unknown[], R> = (
  ctx: CallContext,
  ...args: P
) => R;

const forbidden = (reason?: string) =>
  new SwarmError(
    "rejected",
    "FORBIDDEN",
    reason === undefined ? "call was forbidden" : reason,
    false,
  );

export function guard<
  const G extends readonly unknown[],
  P extends readonly [...G, ...unknown[]],
  R,
>(check: Check<G>, handler: Guarded<P, R>): Guarded<P, R>;
export function guard<const G extends readonly unknown[]>(
  check: Check<G>,
): <P extends readonly [...G, ...unknown[]], R>(
  handler: Guarded<P, R>,
) => Guarded<P, R>;
export function guard(
  check: (ctx: CallContext, ...args: any[]) => boolean | string,
  handler?: (ctx: CallContext, ...args: any[]) => any,
) {
  const bind = (target: (ctx: CallContext, ...args: any[]) => any) =>
    (ctx: CallContext, ...args: any[]) => {
      let verdict: boolean | string;

      try {
        verdict = check(ctx, ...args);
      } catch (error) {
        if (error instanceof SwarmError) {
          throw error;
        }

        throw forbidden(
          error instanceof Error ? error.message : String(error),
        );
      }

      if (verdict === false || typeof verdict === "string") {
        throw forbidden(
          typeof verdict === "string" ? verdict : undefined,
        );
      }

      return target(ctx, ...args);
    };

  return handler === undefined ? bind : bind(handler);
}
