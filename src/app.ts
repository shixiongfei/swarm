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
import { assertTimeout } from "./timeout.ts";
import { Node } from "./node.ts";
import type { FollowOptions } from "./feed.ts";
import type { ServiceDefinition, ServiceView } from "./shared.ts";
import type { Methods } from "./local.ts";
import type { NodeConfig, NodeEvents } from "./node.ts";
import type { Service } from "./service.ts";

type AppListen = string | URL | { url: string | URL; advertise?: string | URL };

export type AppOptions = {
  node: NodeConfig;
  listen?: AppListen[];
  attach?: MessagePort;
  join?: MessagePort;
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
  follow<T, M extends Methods>(
    definition: ServiceDefinition<T, M>,
    options?: FollowOptions,
  ): Promise<ServiceView<T, M>>;
  subscribe<T, M extends Methods>(
    definition: ServiceDefinition<T, M>,
    handler: (state: T) => void,
    options?: FollowOptions,
  ): () => void;
};

function duplicate(service: Service) {
  return new SwarmError(
    "rejected",
    "SERVICE_DUPLICATE",
    `service ${service.name} is already added`,
    false,
  );
}

function attached(service: Service) {
  return new SwarmError(
    "rejected",
    "SERVICE_ATTACHED",
    `service ${service.name} is attached to another node`,
    false,
  );
}

function closed() {
  return new SwarmError("rejected", "APP_CLOSED", "app is stopped", false);
}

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
  private readonly attachPort: MessagePort | undefined;
  private readonly joinPort: MessagePort | undefined;
  private readonly services: Service[];
  private readonly unsubscribes = new Map<object, () => void>();
  private readonly drain: number | undefined;
  private readonly addressesValue: string[] = [];
  private started = false;
  private stopped = false;
  private starting?: Promise<App>;
  private closing?: Promise<void>;

  constructor(options: AppOptions) {
    this.listenEntries = options.listen === undefined ? [] : options.listen;
    this.attachPort = options.attach;
    this.joinPort = options.join;
    this.services = options.services === undefined ? [] : [...options.services];
    this.drain = options.drain === 0 ? undefined : options.drain;

    if (this.drain !== undefined) {
      assertTimeout(this.drain);
    }

    const names = new Set<string>();

    for (const service of this.services) {
      if (service.node !== undefined) {
        throw attached(service);
      }

      if (names.has(service.name)) {
        throw duplicate(service);
      }

      names.add(service.name);
    }

    this.node = new Node(options.node);

    for (const service of this.services) {
      this.track(service);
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
      return Promise.reject(closed());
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
      if (this.attachPort !== undefined) {
        this.node.attach(this.attachPort);
      }

      if (this.joinPort !== undefined) {
        this.node.join(this.joinPort);
      }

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
          throw closed();
        }
      }

      const pending = this.services.find((item) => item.node !== this.node);

      if (pending !== undefined) {
        throw attached(pending);
      }

      this.started = true;

      return this;
    } catch (err) {
      const aborted = this.stopped;

      this.stopped = true;
      this.node.close();

      throw aborted ? closed() : err;
    } finally {
      this.starting = undefined;
    }
  }

  async add(service: Service) {
    if (this.stopped) {
      throw closed();
    }

    if (this.services.includes(service)) {
      return service;
    }

    if (this.services.some((item) => item.name === service.name)) {
      throw duplicate(service);
    }

    if (service.node !== undefined) {
      throw attached(service);
    }

    this.services.push(service);
    this.track(service);

    if (this.started) {
      let failure;

      try {
        await service.attach(this.node);
      } catch (err) {
        failure = err;
      }

      if (this.stopped) {
        failure = closed();
      }

      if (failure !== undefined) {
        service.detach();
        this.unsubscribe(service);

        throw failure;
      }
    }

    return service;
  }

  remove(service: Service) {
    if (service.node === this.node) {
      service.detach();

      return;
    }

    this.unsubscribe(service);
  }

  async follow<T, M extends Methods>(
    definition: ServiceDefinition<T, M>,
    options?: FollowOptions,
  ) {
    if (this.stopped) {
      throw closed();
    }

    const view = await definition.follow(this.node, options);

    if (this.stopped) {
      view.local.unfollow();

      throw closed();
    }

    this.unsubscribes.set(view, view.local.unfollow);

    return view;
  }

  subscribe<T, M extends Methods>(
    definition: ServiceDefinition<T, M>,
    handler: (state: T) => void,
    options?: FollowOptions,
  ) {
    if (this.stopped) {
      throw closed();
    }

    const unsubscribe = definition.subscribe(this.node, handler, options);

    if (this.stopped) {
      unsubscribe();

      throw closed();
    }

    this.unsubscribes.set(unsubscribe, unsubscribe);

    return unsubscribe;
  }

  stop() {
    if (this.closing === undefined) {
      this.closing = this.shutdown();
    }

    return this.closing;
  }

  private async shutdown() {
    this.stopped = true;

    if (this.drain === undefined) {
      this.node.close();
    } else {
      await this.node.close({ drain: this.drain });
    }

    for (const unsubscribe of [...this.unsubscribes.values()]) {
      unsubscribe();
    }

    this.unsubscribes.clear();
  }

  private track(service: Service) {
    if (this.unsubscribes.has(service)) {
      return;
    }

    this.unsubscribes.set(
      service,
      service.events.on("detached", () => this.unsubscribe(service)),
    );
  }

  private unsubscribe(service: Service) {
    const index = this.services.indexOf(service);

    if (index >= 0) {
      this.services.splice(index, 1);
    }

    this.unsubscribes.get(service)?.();
    this.unsubscribes.delete(service);
  }
}

export function createApp(options: AppOptions): App {
  return new AppImpl(options);
}
