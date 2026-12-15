/*
 * unixdiscovery.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { createHash } from "node:crypto";
import {
  chmod,
  mkdir,
  readdir,
  rmdir,
  stat,
  unlink,
  utimes,
  writeFile,
} from "node:fs/promises";
import { connect, createServer } from "node:net";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { eventlite } from "eventlite.js";
import { rethrowAsync } from "./events.ts";
import { createEpoch } from "./epoch.ts";
import type { Socket } from "node:net";
import type { Epoch } from "./epoch.ts";

export type UnixDiscoveryConfig = {
  nodeId: string;
  cluster: string;
  secret: string;
  dir?: string;
  interval?: number;
  epoch?: Epoch;
  onError?: (error: unknown) => void;
};

export type UnixDiscoveryEvents = {
  accept: (socket: Socket) => void;
  connect: (socket: Socket) => void;
  error: (error: Error) => void;
};

const defaultInterval = 3000;
const staleTicks = 4;
const minStaleAfter = 30000;
const maxStaleFailures = 3;
const keyLength = 16;
const dirMode = 0o700;
const socketMode = 0o600;
const suffix = ".sock";
const isWindows = process.platform === "win32";
const pipePrefix = "\\\\.\\pipe\\swarm";

export class UnixDiscovery {
  readonly events = eventlite<UnixDiscoveryEvents>({
    isolate: { onError: (error) => this.onError(error) },
  });

  readonly dir: string;

  private readonly ownsDir: boolean;
  private readonly onError: (error: unknown) => void;
  private readonly pipe: string;
  private readonly key: string;
  private readonly interval: number;
  private readonly staleAfter: number;
  private readonly server = createServer((socket) => this.onAccept(socket));
  private readonly dials = new Map<string, Socket>();
  private readonly failures = new Map<string, number>();
  private timer: ReturnType<typeof setInterval> | undefined;
  private path: string | undefined;
  private readonly epoch: Epoch;

  constructor(config: UnixDiscoveryConfig) {
    const hash = discoveryHash(config.cluster, config.secret);

    this.dir =
      config.dir !== undefined ? config.dir : join(tmpdir(), "swarm", hash);
    this.ownsDir = config.dir === undefined;
    this.pipe = isWindows ? `${pipePrefix}-${hash}-` : "";
    this.key = config.nodeId.slice(0, keyLength);
    this.interval =
      config.interval !== undefined ? config.interval : defaultInterval;
    this.staleAfter = Math.max(this.interval * staleTicks, minStaleAfter);
    this.onError = config.onError ?? rethrowAsync;
    this.epoch = config.epoch !== undefined ? config.epoch : createEpoch();

    this.epoch.signal.addEventListener("abort", () => this.teardown(), {
      once: true,
    });
  }

  get active() {
    return this.path !== undefined;
  }

  async open() {
    if (!this.epoch.live) {
      return;
    }

    await mkdir(this.dir, { recursive: true, mode: dirMode });

    const marker = join(this.dir, `${this.key}${suffix}`);
    const endpoint = isWindows ? `${this.pipe}${this.key}` : marker;

    if (!isWindows) {
      await unlink(marker).catch(ignore);
    }

    await new Promise<void>((resolve, reject) => {
      const onError = (error: Error) => reject(error);

      this.server.once("error", onError);
      this.server.listen(endpoint, () => {
        this.server.off("error", onError);
        this.server.on("error", (error) => this.events.emit("error", error));
        resolve();
      });
    });

    if (!this.epoch.live) {
      if (this.server.listening) {
        this.server.close();
      }

      await unlink(marker).catch(ignore);
      return;
    }

    this.path = marker;

    if (isWindows) {
      await writeFile(marker, "");
    } else {
      await chmod(marker, socketMode).catch(ignore);
    }

    await this.scan();

    if (!this.epoch.live) {
      return;
    }

    this.timer = setInterval(() => void this.scan(), this.interval);
  }

  close() {
    this.epoch.abort();
  }

  private teardown() {
    if (this.timer !== undefined) {
      clearInterval(this.timer);
      this.timer = undefined;
    }

    for (const socket of this.dials.values()) {
      socket.destroy();
    }

    this.dials.clear();
    this.failures.clear();

    if (this.server.listening) {
      this.server.close();
    }

    const path = this.path;
    this.path = undefined;

    if (path !== undefined) {
      if (this.ownsDir) {
        void unlink(path)
          .catch(ignore)
          .then(() => rmdir(this.dir))
          .catch(ignore);
      } else {
        void unlink(path).catch(ignore);
      }
    }
  }

  private onAccept(socket: Socket) {
    if (!this.epoch.live) {
      socket.destroy();
      return;
    }

    this.events.emit("accept", socket);
  }

  private async scan() {
    if (!this.epoch.live) {
      return;
    }

    const path = this.path;

    if (path !== undefined) {
      const now = new Date();

      await utimes(path, now, now).catch(ignore);
    }

    let names: string[];

    try {
      names = await readdir(this.dir);
    } catch {
      return;
    }

    const seen = new Set<string>();

    for (const name of names) {
      if (!name.endsWith(suffix)) {
        continue;
      }

      if (this.key >= name.slice(0, -suffix.length)) {
        continue;
      }

      const path = join(this.dir, name);

      seen.add(path);

      if (this.dials.has(path)) {
        continue;
      }

      this.dial(path);
    }

    for (const path of this.failures.keys()) {
      if (!seen.has(path)) {
        this.failures.delete(path);
      }
    }
  }

  private async reap(path: string) {
    let mtime: number;

    try {
      mtime = (await stat(path)).mtimeMs;
    } catch {
      return;
    }

    if (Date.now() - mtime < this.staleAfter) {
      return;
    }

    try {
      await unlink(path);
    } catch {
      return;
    }

    this.failures.delete(path);
  }

  private endpoint(path: string) {
    if (!isWindows) {
      return path;
    }

    return `${this.pipe}${basename(path).slice(0, -suffix.length)}`;
  }

  private dial(path: string) {
    if (!this.epoch.live) {
      return;
    }

    const socket = connect(this.endpoint(path));

    this.dials.set(path, socket);

    const forget = () => {
      if (this.dials.get(path) === socket) {
        this.dials.delete(path);
      }
    };

    const onError = (error: NodeJS.ErrnoException) => {
      forget();
      socket.destroy();

      if (
        error.code !== "ECONNREFUSED" &&
        error.code !== "ENOTSOCK" &&
        error.code !== "ENOENT"
      ) {
        this.events.emit("error", error);
        return;
      }

      const previous = this.failures.get(path);
      const failures = previous === undefined ? 1 : previous + 1;

      this.failures.set(path, failures);

      if (failures < maxStaleFailures) {
        return;
      }

      void this.reap(path);
    };

    socket.once("error", onError);
    socket.once("close", forget);
    socket.once("connect", () => {
      socket.off("error", onError);
      this.failures.delete(path);

      if (!this.epoch.live) {
        forget();
        socket.destroy();
        return;
      }

      this.events.emit("connect", socket);
    });
  }
}

function discoveryHash(cluster: string, secret: string) {
  return createHash("sha256")
    .update(`${cluster}\u0000${secret}`)
    .digest("hex")
    .slice(0, 12);
}

function ignore() {}
