/*
 * app.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

import { SwarmError } from "./errors.ts";
import { Node } from "./node.ts";
import type { NodeConfig, NodeEvents } from "./node.ts";
import type { Service } from "./service.ts";

type AppListen = string | URL | { url: string | URL; advertise?: string | URL };

export type AppOptions = {
  node: NodeConfig;
  listen?: AppListen[];
  services?: Service[];
  drain?: number;
  onError?: NodeEvents["error"];
};

export type App = {
  readonly node: Node;
  readonly addresses: readonly string[];
  start(): Promise<App>;
  stop(): Promise<void>;
  add(service: Service): Promise<Service>;
  remove(service: Service): void;
};

function addressOf(url: string | URL, host: string, port: number) {
  const parsed = new URL(String(url));

  parsed.username = "";
  parsed.password = "";
  parsed.hostname = host.includes(":") ? `[${host}]` : host;
  parsed.port = String(port);

  return parsed.toString();
}

class AppImpl implements App {
  readonly node: Node;

  private readonly listenEntries: AppListen[];
  private readonly services: Service[];
  private readonly subscriptions = new Map<Service, () => void>();
  private readonly drain: number | undefined;
  private readonly addressesValue: string[] = [];
  private started = false;
  private stopped = false;
  private starting?: Promise<App>;
  private closing?: Promise<void>;

  constructor(options: AppOptions) {
    this.node = new Node(options.node);
    this.listenEntries = options.listen === undefined ? [] : options.listen;
    this.services = options.services === undefined ? [] : [...options.services];
    this.drain = options.drain;

    for (const service of this.services) {
      this.watch(service);
    }

    if (options.onError !== undefined) {
      this.node.events.on("error", options.onError);
    }

    this.node.events.on("close", () => {
      void this.stop();
    });
  }

  get addresses() {
    return [...this.addressesValue];
  }

  start(): Promise<App> {
    if (this.stopped) {
      return Promise.reject(
        new SwarmError("rejected", "APP_CLOSED", "app is stopped", false),
      );
    }

    if (this.started) {
      return Promise.resolve(this);
    }

    if (this.starting === undefined) {
      this.starting = this.boot();
    }

    return this.starting;
  }

  private async boot(): Promise<App> {
    try {
      for (const entry of this.listenEntries) {
        const plain = typeof entry === "string" || entry instanceof URL;
        const url = plain ? entry : entry.url;
        const advertise = plain ? undefined : entry.advertise;
        const { host, port } = await this.node.listen(
          url,
          advertise === undefined ? {} : { advertise },
        );

        this.addressesValue.push(addressOf(url, host, port));
      }

      for (;;) {
        const service = this.services.find((item) => item.state === "idle");

        if (service === undefined) {
          break;
        }

        await service.attach(this.node);

        if (this.stopped) {
          throw new SwarmError("rejected", "CLOSED", "node is closed", false);
        }
      }

      this.started = true;

      return this;
    } catch (err) {
      this.stopped = true;
      this.node.close();
      throw err;
    } finally {
      this.starting = undefined;
    }
  }

  async add(service: Service) {
    if (this.stopped) {
      throw new SwarmError("rejected", "APP_CLOSED", "app is stopped", false);
    }

    if (this.services.includes(service)) {
      return service;
    }

    this.services.push(service);
    this.watch(service);

    if (this.started) {
      try {
        await service.attach(this.node);
      } catch (err) {
        this.drop(service);

        throw err;
      }
    }

    return service;
  }

  remove(service: Service) {
    const index = this.services.indexOf(service);

    if (index < 0) {
      return;
    }

    this.services.splice(index, 1);
    this.unwatch(service);
    service.detach();
  }

  stop() {
    if (this.closing === undefined) {
      this.closing = this.shutdown();
    }

    return this.closing;
  }

  private async shutdown() {
    this.stopped = true;

    const services = [...this.services];

    for (const service of services) {
      service.detach();
    }

    for (const service of services) {
      this.unwatch(service);
    }

    if (this.drain === undefined) {
      this.node.close();
      return;
    }

    await this.node.close({ drain: this.drain });
  }

  private watch(service: Service) {
    if (this.subscriptions.has(service)) {
      return;
    }

    this.subscriptions.set(
      service,
      service.events.on("detached", () => this.drop(service)),
    );
  }

  private drop(service: Service) {
    const index = this.services.indexOf(service);

    if (index >= 0) {
      this.services.splice(index, 1);
    }
  }

  private unwatch(service: Service) {
    this.subscriptions.get(service)?.();
    this.subscriptions.delete(service);
  }
}

export function createApp(options: AppOptions): App {
  return new AppImpl(options);
}
