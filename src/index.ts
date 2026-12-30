/*
 * index.ts
 *
 * Copyright (c) 2026 Xiongfei Shi
 *
 * Author: Xiongfei Shi <xiongfei.shi(a)icloud.com>
 * License: Apache-2.0
 *
 * https://github.com/shixiongfei/swarm
 */

export * from "./errors.ts";
export * from "./node.ts";
export * from "./serial.ts";
export * from "./guard.ts";
export { defineService } from "./service.ts";
export type {
  ServiceStatus,
  StatefulService,
  StatelessService,
  StatelessDefinition,
  StatefulDefinition,
  StatelessOptions,
  StatefulOptions,
  StatelessSpec,
  StatefulSpec,
  StatelessActionsContext,
  StatefulActionsContext,
  SetupOptions,
} from "./service.ts";
export type { StateChange } from "./feed.ts";
export type {
  FollowOptions,
  LocalState,
  RemoteActions,
  RemoteAll,
  RemoteApi,
  StatelessView,
  StatefulView,
} from "./view.ts";
export type { DiscoveryOptions } from "./discovery.ts";
export type {
  ConnectOptions,
  ListenOptions,
  TcpListenOptions,
  WsListenOptions,
} from "./transport.ts";
export type { WsTlsOptions } from "./wsclient.ts";
export type { LinkCloseReason } from "./nodelink.ts";
export type { LinkTransport } from "./link.ts";
export type { PortLike } from "./linkport.ts";
export type { PassiveMode } from "./envelope.ts";
export type { MulticastOptions } from "./multicast.ts";
export type { NodeMember } from "./membership.ts";
export type { CallContext, Methods, TopicHandler } from "./nodelocal.ts";
export type { WaitOptions } from "./timeout.ts";
export type { StateApi } from "./owner.ts";
export type { CallResult } from "./router.ts";
export type {
  Instance,
  InstanceMeta,
  InstancePhase,
  WatchHandler,
  WatchEvent,
} from "./registry.ts";
