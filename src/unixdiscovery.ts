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
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { eventlite } from "eventlite.js";
import { rethrowAsync } from "./events.ts";
import { isPassiveMode } from "./envelope.ts";
import type { Socket } from "node:net";
import type { DiscoveryEndpoint } from "./discovery.ts";
import type { PassiveMode } from "./envelope.ts";
import type { Epoch } from "./epoch.ts";

export type UnixDiscoveryConfig = {
  nodeId: string;
  cluster: string;
  secret: string;
  passive?: PassiveMode;
  dir?: string;
  interval?: number;
  epoch: Epoch;
  onError?: (error: unknown) => void;
};

export type UnixDiscoveryEvents = {
  accept: (socket: Socket) => void;
  endpoints: (endpoints: DiscoveryEndpoint[]) => void;
  error: (error: Error) => void;
};

const defaultInterval = 3000;
const staleTicks = 4;
const minStaleAfter = 30000;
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
  private readonly marker: string;
  private readonly interval: number;
  private readonly staleAfter: number;
  private readonly server = createServer((socket) => this.onAccept(socket));
  private readonly announced = new Map<
    string,
    { endpoint: DiscoveryEndpoint; missing: boolean }
  >();
  private timer: ReturnType<typeof setInterval> | undefined;
  private path: string | undefined;
  private readonly epoch: Epoch;
  private readonly reportServerError = (error: Error) => {
    this.events.emit("error", error);
  };
  private reviving = false;

  constructor(config: UnixDiscoveryConfig) {
    const hash = discoveryHash(config.cluster, config.secret);

    this.dir = config.dir ?? join(tmpdir(), "swarm", hash);
    this.ownsDir = config.dir === undefined;
    this.pipe = isWindows ? `${pipePrefix}-${hash}-` : "";
    this.marker = `${config.nodeId}${
      config.passive === undefined ? "" : `.${config.passive}`
    }${suffix}`;
    this.interval = config.interval ?? defaultInterval;
    this.staleAfter = Math.max(this.interval * staleTicks, minStaleAfter);
    this.onError = config.onError ?? rethrowAsync;
    this.epoch = config.epoch;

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

    const marker = join(this.dir, this.marker);

    await this.publish(marker);

    if (!this.epoch.live) {
      return;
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
      await this.refresh(path);
    }

    let names: string[];

    try {
      names = await readdir(this.dir);
    } catch {
      return;
    }

    const endpoints: DiscoveryEndpoint[] = [];

    for (const name of names) {
      if (!name.endsWith(suffix)) {
        continue;
      }

      if (name === this.marker) {
        continue;
      }

      const stem = name.slice(0, -suffix.length);
      const dot = stem.indexOf(".");
      let nodeId = stem;
      let passive: PassiveMode | undefined;

      if (dot >= 0) {
        const role = stem.slice(dot + 1);

        if (!isPassiveMode(role)) {
          continue;
        }

        nodeId = stem.slice(0, dot);
        passive = role;
      }

      const marker = join(this.dir, name);
      let mtime: number;

      try {
        mtime = (await stat(marker)).mtimeMs;
      } catch {
        continue;
      }

      if (Date.now() - mtime >= this.staleAfter) {
        continue;
      }

      endpoints.push({
        addr: marker,
        target: this.endpoint(marker),
        nodeId,
        passive,
      });
    }

    if (!this.epoch.live) {
      return;
    }

    const fresh = new Set(endpoints.map((endpoint) => endpoint.addr));
    const merged = [...endpoints];

    for (const [addr, announced] of this.announced) {
      if (fresh.has(addr)) {
        continue;
      }

      if (announced.missing) {
        this.announced.delete(addr);
      } else {
        announced.missing = true;
        merged.push(announced.endpoint);
      }
    }

    for (const endpoint of endpoints) {
      this.announced.set(endpoint.addr, { endpoint, missing: false });
    }

    this.events.emit("endpoints", merged);
  }

  private endpoint(path: string) {
    if (!isWindows) {
      return path;
    }

    return `${this.pipe}${basename(path).slice(0, -suffix.length)}`;
  }

  private listen(endpoint: string) {
    return new Promise<void>((resolve, reject) => {
      const onError = (error: Error) => reject(error);

      this.server.once("error", onError);
      this.server.listen(endpoint, () => {
        this.server.off("error", onError);
        resolve();
      });
    });
  }

  private async publish(marker: string) {
    this.server.off("error", this.reportServerError);

    if (this.server.listening) {
      this.server.close();
    }

    if (!isWindows) {
      await unlink(marker).catch(ignore);
    }

    try {
      await this.listen(this.endpoint(marker));

      if (!this.epoch.live) {
        this.server.close();
        await unlink(marker).catch(ignore);
        return;
      }

      this.server.on("error", this.reportServerError);
      this.path = marker;

      if (isWindows) {
        await writeFile(marker, "");
      } else {
        await chmod(marker, socketMode).catch(ignore);
      }
    } catch (error) {
      this.server.on("error", this.reportServerError);
      throw error;
    }
  }

  private async refresh(path: string) {
    const now = new Date();

    try {
      await utimes(path, now, now);
      return;
    } catch {
      if (!this.epoch.live) {
        return;
      }
    }

    if (this.reviving) {
      return;
    }

    this.reviving = true;

    try {
      if (isWindows) {
        await writeFile(path, "").catch((error) => {
          if (this.epoch.live) {
            this.events.emit("error", error);
          }
        });

        if (!this.epoch.live) {
          await unlink(path).catch(ignore);
        }
      } else {
        await this.publish(path);
      }
    } catch (error) {
      if (this.epoch.live) {
        this.events.emit(
          "error",
          error instanceof Error ? error : new Error(String(error)),
        );
      }
    } finally {
      this.reviving = false;
    }
  }
}

function discoveryHash(cluster: string, secret: string) {
  return createHash("sha256")
    .update(`${cluster}\u0000${secret}`)
    .digest("hex")
    .slice(0, 12);
}

function ignore() {}
