/*
 * serial.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { SwarmError } from "./errors.ts";
import type { CallContext, Methods } from "./nodelocal.ts";

const cancelled = () =>
  new SwarmError("cancelled", "CANCELLED", "call was cancelled");

export function serial<M extends Methods<M>>(methods: M): M {
  let tail: Promise<unknown> = Promise.resolve();
  const wrapped: Record<string | symbol, unknown> = {};

  for (const [name, value] of Object.entries(methods)) {
    if (typeof value !== "function") {
      wrapped[name] = value;
      continue;
    }

    wrapped[name] = (ctx: CallContext, ...args: unknown[]) => {
      const reason = () => {
        const cause = ctx.signal.reason;

        return cause instanceof SwarmError ? cause : cancelled();
      };

      if (ctx.signal.aborted) {
        return Promise.reject(reason());
      }

      let onAbort!: () => void;

      const aborted = new Promise<never>((_, reject) => {
        onAbort = () => reject(reason());
        ctx.signal.addEventListener("abort", onAbort, { once: true });
      });

      const run = () => {
        if (ctx.signal.aborted) {
          throw reason();
        }

        return value.call(methods, ctx, ...args);
      };

      const call = tail.then(run, run);

      tail = call.then(
        () => {},
        () => {},
      );

      const result = Promise.race([call, aborted]);

      void result.then(
        () => ctx.signal.removeEventListener("abort", onAbort),
        () => ctx.signal.removeEventListener("abort", onAbort),
      );

      return result;
    };
  }

  return wrapped as unknown as M;
}
