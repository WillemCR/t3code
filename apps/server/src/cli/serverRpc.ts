import {
  EnvironmentHttpApi,
  ORCHESTRATION_PROTOCOL_QUERY_PARAM,
  ORCHESTRATION_PROTOCOL_VERSION,
  WsRpcGroup,
  type AuthEnvironmentScope,
} from "@t3tools/contracts";
import {
  joinSocketFrameParts,
  SOCKET_FRAME_PARTS_QUERY_PARAM,
} from "@t3tools/shared/socketFrameParts";
import * as NodeSocket from "@effect/platform-node/NodeSocket";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Redacted from "effect/Redacted";
import * as References from "effect/References";
import * as Runtime from "effect/Runtime";
import * as Schema from "effect/Schema";
import { GlobalFlag } from "effect/cli";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpApiClient from "effect/http-api/HttpApiClient";
import * as RpcClient from "effect/rpc/RpcClient";
import * as RpcSerialization from "effect/rpc/RpcSerialization";
import * as Socket from "effect/socket/Socket";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import { readLiveServerRuntimeState } from "../serverRuntimeState.ts";
import { resolveCliAuthConfig } from "./config.ts";

/** A failure the CLI explains in one line, without a stack. */
export class ServerRpcCliError extends Schema.TaggedError<ServerRpcCliError>()(
  "ServerRpcCliError",
  { detail: Schema.String },
) {
  override readonly [Runtime.errorReported] = false;
  override get message(): string {
    return this.detail;
  }
}

const isServerRpcCliError = Schema.is(ServerRpcCliError);

export const reportServerRpcErrors = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.tapError((error) =>
      isServerRpcCliError(error) ? Console.error(error.message) : Effect.void,
    ),
  );

export const describeCause = (cause: unknown) =>
  Predicate.hasProperty(cause, "message") ? String(cause.message) : String(cause);

interface ServerEndpoint {
  readonly origin: string;
  readonly token: string;
}

/** Opens one RPC socket the way remote clients do: bearer token, then a short-lived RPC ticket. */
const connectServerRpc = Effect.fn("cli.serverRpc.connect")(function* (endpoint: ServerEndpoint) {
  const http = yield* HttpApiClient.make(EnvironmentHttpApi, { baseUrl: endpoint.origin }).pipe(
    Effect.provide(FetchHttpClient.layer),
  );
  const issued = yield* http.auth
    .webSocketTicketFor({
      params: { use: "rpc" },
      headers: { authorization: `Bearer ${endpoint.token}` },
    })
    .pipe(
      Effect.mapError(
        (cause) =>
          new ServerRpcCliError({
            detail: `Could not sign in to the T3 Code server at ${endpoint.origin}: ${String(cause)}`,
          }),
      ),
    );
  const url = new URL("/ws", endpoint.origin);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  url.searchParams.set("wsTicket", Redacted.value(issued.ticket));
  url.searchParams.set(ORCHESTRATION_PROTOCOL_QUERY_PARAM, String(ORCHESTRATION_PROTOCOL_VERSION));
  url.searchParams.set(SOCKET_FRAME_PARTS_QUERY_PARAM, "1");

  const layerSocket = Layer.effect(
    Socket.Socket,
    Effect.map(Effect.service(Socket.Socket), joinSocketFrameParts),
  ).pipe(
    Layer.provide(Socket.layerWebSocket(url.toString())),
    Layer.provide(NodeSocket.layerWebSocketConstructor),
  );
  const layerProtocol = Layer.effect(
    RpcClient.Protocol,
    RpcClient.makeProtocolSocket({ retryTransientErrors: false }),
  ).pipe(Layer.provide(Layer.mergeAll(layerSocket, RpcSerialization.layerJson)));
  const protocol = yield* Layer.build(layerProtocol);
  return yield* RpcClient.make(WsRpcGroup).pipe(Effect.provide(protocol));
});

export type ServerRpcClient = Effect.Success<ReturnType<typeof connectServerRpc>>;

/**
 * Runs `run` against a server's RPC. With `origin`, the caller's bearer token from `tokenEnv`.
 * Otherwise this machine's running server, through a session its owner issues with only
 * `scopes`, revoked when the command ends.
 */
export const withServerRpc = Effect.fn("cli.serverRpc.withServerRpc")(function* <A, E, R>(
  options: {
    readonly baseDir: Option.Option<string>;
    readonly origin: Option.Option<string>;
    readonly tokenEnv: string;
    readonly scopes: ReadonlyArray<AuthEnvironmentScope>;
    readonly label: string;
  },
  run: (client: ServerRpcClient) => Effect.Effect<A, E, R>,
) {
  if (Option.isSome(options.origin)) {
    const token = yield* Config.Redacted(options.tokenEnv).pipe(
      Effect.mapError(
        () =>
          new ServerRpcCliError({ detail: `--origin needs a bearer token in ${options.tokenEnv}.` }),
      ),
    );
    return yield* connectServerRpc({
      origin: options.origin.value,
      token: Redacted.value(token),
    }).pipe(Effect.flatMap(run), Effect.scoped);
  }
  const logLevel = yield* GlobalFlag.LogLevel;
  const config = yield* resolveCliAuthConfig({ baseDir: options.baseDir }, logLevel);
  return yield* Effect.gen(function* () {
    const runtimeState = yield* readLiveServerRuntimeState(config.serverRuntimeStatePath);
    if (Option.isNone(runtimeState)) {
      return yield* new ServerRpcCliError({
        detail: `No running T3 Code server uses ${config.baseDir}. Start T3 Code, then retry.`,
      });
    }
    const environmentAuth = yield* EnvironmentAuth.EnvironmentAuth;
    const session = yield* Effect.acquireRelease(
      environmentAuth.issueSession({ scopes: options.scopes, subject: "cli", label: options.label }),
      ({ sessionId }) =>
        environmentAuth.revokeSession(sessionId).pipe(Effect.ignore({ log: true })),
    );
    const client = yield* connectServerRpc({
      origin: runtimeState.value.origin,
      token: session.token,
    });
    return yield* run(client);
  }).pipe(
    Effect.scoped,
    Effect.provide(
      EnvironmentAuth.layerRuntime.pipe(
        Layer.provide(ServerConfig.layer(config)),
        Layer.provide(Layer.succeed(References.MinimumLogLevel, config.logLevel)),
      ),
    ),
  );
});
