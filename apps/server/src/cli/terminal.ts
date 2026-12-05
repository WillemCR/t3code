import {
  AuthTerminalOperateScope,
  AuthTerminalReadScope,
  chunkTerminalWrite,
  EnvironmentHttpApi,
  ORCHESTRATION_PROTOCOL_QUERY_PARAM,
  ORCHESTRATION_PROTOCOL_VERSION,
  WS_METHODS,
  WsRpcGroup,
  type TerminalAttachStreamEvent,
  type TerminalSummary,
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
import * as Queue from "effect/Queue";
import * as Redacted from "effect/Redacted";
import * as References from "effect/References";
import * as Runtime from "effect/Runtime";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { Argument, Command, Flag, GlobalFlag } from "effect/cli";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpApiClient from "effect/http-api/HttpApiClient";
import * as RpcClient from "effect/rpc/RpcClient";
import * as RpcSerialization from "effect/rpc/RpcSerialization";
import * as Socket from "effect/socket/Socket";
import { StringDecoder } from "node:string_decoder";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import { readPersistedServerRuntimeState } from "../serverRuntimeState.ts";
import { projectLocationFlags, resolveCliAuthConfig } from "./config.ts";

/** Ctrl-] leaves the terminal running and ends this client, as in telnet. */
const DETACH_BYTE = 0x1d;
const CLEAR_SCREEN = "\x1b[H\x1b[2J\x1b[3J";
const TOKEN_ENV = "T3CODE_TERMINAL_TOKEN";

export class TerminalCliError extends Schema.TaggedError<TerminalCliError>()("TerminalCliError", {
  detail: Schema.String,
}) {
  override readonly [Runtime.errorReported] = false;
  override get message(): string {
    return this.detail;
  }
}

const isTerminalCliError = Schema.is(TerminalCliError);

const reportTerminalErrors = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.tapError((error) =>
      isTerminalCliError(error) ? Console.error(error.message) : Effect.void,
    ),
  );

interface TerminalEndpoint {
  readonly origin: string;
  readonly token: string;
}

/** Opens one RPC socket the way remote clients do: bearer token, then a short-lived RPC ticket. */
const connectTerminalClient = Effect.fn("cli.terminal.connect")(function* (
  endpoint: TerminalEndpoint,
) {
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
          new TerminalCliError({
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

type TerminalClient = Effect.Success<ReturnType<typeof connectTerminalClient>>;

const originFlag = Flag.String("origin").pipe(
  Flag.withDescription(
    `Server to connect to, e.g. https://host:3773. Reads a bearer token with terminal scopes from ${TOKEN_ENV}. Defaults to the server running on this machine.`,
  ),
  Flag.optional,
);

const terminalFlags = { ...projectLocationFlags, origin: originFlag } as const;

/**
 * Remote: the caller's token. Local: a session this machine's owner issues for the
 * duration of the command, holding only terminal scopes, revoked when the command ends.
 */
const withTerminalClient = Effect.fn("cli.terminal.withTerminalClient")(function* <A, E, R>(
  flags: { readonly baseDir: Option.Option<string>; readonly origin: Option.Option<string> },
  run: (client: TerminalClient) => Effect.Effect<A, E, R>,
) {
  if (Option.isSome(flags.origin)) {
    const token = yield* Config.Redacted(TOKEN_ENV).pipe(
      Effect.mapError(
        () => new TerminalCliError({ detail: `--origin needs a bearer token in ${TOKEN_ENV}.` }),
      ),
    );
    return yield* connectTerminalClient({
      origin: flags.origin.value,
      token: Redacted.value(token),
    }).pipe(Effect.flatMap(run), Effect.scoped);
  }
  const logLevel = yield* GlobalFlag.LogLevel;
  const config = yield* resolveCliAuthConfig(flags, logLevel);
  return yield* Effect.gen(function* () {
    const runtimeState = yield* readPersistedServerRuntimeState(config.serverRuntimeStatePath);
    if (Option.isNone(runtimeState)) {
      return yield* new TerminalCliError({
        detail: `No running T3 Code server uses ${config.baseDir}. Start T3 Code, then retry.`,
      });
    }
    const environmentAuth = yield* EnvironmentAuth.EnvironmentAuth;
    const session = yield* Effect.acquireRelease(
      environmentAuth.issueSession({
        scopes: [AuthTerminalReadScope, AuthTerminalOperateScope],
        subject: "cli",
        label: "t3 terminal",
      }),
      ({ sessionId }) =>
        environmentAuth.revokeSession(sessionId).pipe(Effect.ignore({ log: true })),
    );
    const client = yield* connectTerminalClient({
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

const jsonFlag = Flag.Boolean("json").pipe(
  Flag.withDescription("Print JSON."),
  Flag.withDefault(false),
);
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

const formatSummary = (terminal: TerminalSummary) =>
  [
    terminal.threadId,
    terminal.terminalId,
    terminal.status,
    terminal.hasRunningSubprocess ? "busy" : "idle",
    terminal.label,
    terminal.cwd,
  ].join("\t");

const terminalListCommand = Command.make("list", { ...terminalFlags, json: jsonFlag }).pipe(
  Command.withDescription("List the terminals on the server, newest first."),
  Command.withHandler((flags) =>
    withTerminalClient(flags, (client) =>
      client[WS_METHODS.subscribeTerminalMetadata]({}).pipe(
        Stream.filter((event) => event.type === "snapshot"),
        Stream.runHead,
        Effect.flatMap((first) => {
          const terminals = Option.match(first, {
            onNone: () => [],
            onSome: (event) => (event.type === "snapshot" ? event.terminals : []),
          });
          return flags.json
            ? Console.log(encodeJson(terminals))
            : Effect.forEach(terminals, (terminal) => Console.log(formatSummary(terminal)), {
                discard: true,
              });
        }),
      ),
    ).pipe(reportTerminalErrors),
  ),
);

/** Echo delay: time from sending input to the next output the server pushes back. */
const makeEchoTimer = () => {
  const samples: Array<number> = [];
  let pendingSince: number | null = null;
  return {
    sent: () => {
      pendingSince ??= performance.now();
    },
    output: () => {
      if (pendingSince === null) return;
      samples.push(performance.now() - pendingSince);
      pendingSince = null;
    },
    report: () => {
      if (samples.length === 0) return "No echo samples: nothing was typed.";
      const sorted = [...samples].sort((a, b) => a - b);
      const at = (q: number) =>
        sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))]!.toFixed(1);
      return `Echo delay over ${sorted.length} samples (ms): p50 ${at(0.5)}  p95 ${at(0.95)}  p99 ${at(0.99)}  max ${sorted.at(-1)!.toFixed(1)}`;
    },
  };
};

type AttachOutcome = "detached" | "closed" | "hangup";

const attachToTerminal = Effect.fn("cli.terminal.attach")(function* (
  client: TerminalClient,
  target: { readonly threadId: string; readonly terminalId: string },
  measure: boolean,
) {
  const stdin = process.stdin;
  const stdout = process.stdout;
  if (!stdin.isTTY || !stdout.isTTY) {
    return yield* new TerminalCliError({ detail: "t3 terminal attach needs a terminal." });
  }
  const echo = makeEchoTimer();

  const render = (event: TerminalAttachStreamEvent): AttachOutcome | null => {
    switch (event.type) {
      case "snapshot":
      case "restarted":
        stdout.write(CLEAR_SCREEN + event.snapshot.history);
        if (event.snapshot.status === "exited") stdout.write("\r\n[program exited]\r\n");
        return null;
      case "output":
        echo.output();
        stdout.write(event.data);
        return null;
      case "cleared":
        stdout.write(CLEAR_SCREEN);
        return null;
      case "exited":
        stdout.write(
          `\r\n[program exited${event.exitCode === null ? "" : ` with code ${event.exitCode}`}]\r\n`,
        );
        return null;
      case "error":
        stdout.write(`\r\n[terminal error: ${event.message}]\r\n`);
        return null;
      case "closed":
        return "closed";
      case "activity":
        return null;
    }
  };

  // The terminal is attached only by id: with no cwd the server never starts a program for us.
  // A pty that never got a size reports 0; then the server keeps the current grid.
  const grid = () =>
    stdout.columns > 0 && stdout.rows > 0
      ? { cols: Math.min(stdout.columns, 1000), rows: Math.min(stdout.rows, 500) }
      : null;

  const output = client[WS_METHODS.terminalAttach]({
    ...target,
    ...grid(),
    resume: true,
  }).pipe(
    Stream.map(render),
    Stream.filter((outcome) => outcome !== null),
    Stream.runHead,
    Effect.map(Option.getOrElse((): AttachOutcome => "closed")),
    Effect.mapError(
      (cause) =>
        new TerminalCliError({
          detail: `Terminal ${target.threadId}/${target.terminalId}: ${
            Predicate.hasProperty(cause, "message") ? String(cause.message) : String(cause)
          }`,
        }),
    ),
  );

  const inputChunks = Stream.callback<Buffer>((queue) =>
    Effect.acquireRelease(
      Effect.sync(() => {
        const onData = (chunk: Buffer) => Queue.offerUnsafe(queue, chunk);
        stdin.on("data", onData);
        stdin.resume();
        return onData;
      }),
      (onData) =>
        Effect.sync(() => {
          stdin.off("data", onData);
          stdin.pause();
        }),
    ),
  );
  const decoder = new StringDecoder("utf8");
  const input = inputChunks.pipe(
    Stream.mapEffect((chunk) => {
      const detachAt = chunk.indexOf(DETACH_BYTE);
      const text = decoder.write(detachAt < 0 ? chunk : chunk.subarray(0, detachAt));
      const writes = Effect.forEach(
        text.length === 0 ? [] : chunkTerminalWrite(text),
        (data) => {
          echo.sent();
          return client[WS_METHODS.terminalWrite]({ ...target, data });
        },
        { discard: true },
      );
      return Effect.as(writes, detachAt >= 0);
    }),
    Stream.takeUntil((detach) => detach),
    Stream.runDrain,
    Effect.as<AttachOutcome>("detached"),
  );

  const resizes = Stream.callback<void>((queue) =>
    Effect.acquireRelease(
      Effect.sync(() => {
        const onResize = () => Queue.offerUnsafe(queue, undefined);
        stdout.on("resize", onResize);
        return onResize;
      }),
      (onResize) => Effect.sync(() => stdout.off("resize", onResize)),
    ),
  ).pipe(
    Stream.runForEach(() => {
      const size = grid();
      return size === null
        ? Effect.void
        : client[WS_METHODS.terminalResize]({ ...target, ...size });
    }),
    Effect.andThen(Effect.never),
  );

  // Closing the window hangs up; end normally so the session is revoked.
  const hangup = Effect.callback<AttachOutcome>((resume) => {
    const onHangup = () => resume(Effect.succeed("hangup"));
    process.once("SIGHUP", onHangup);
    return Effect.sync(() => process.off("SIGHUP", onHangup));
  });

  const outcome = yield* Effect.acquireUseRelease(
    Effect.sync(() => stdin.setRawMode(true)),
    // The first to end wins, failures included: a dropped socket must not leave the window hanging.
    () => Effect.raceAllFirst([output, input, resizes, hangup]),
    () => Effect.sync(() => stdin.setRawMode(false)),
  );
  if (outcome === "closed") yield* Console.error("\r\n[terminal closed]");
  if (measure) yield* Console.error(echo.report());
});

const terminalAttachCommand = Command.make("attach", {
  ...terminalFlags,
  thread: Argument.String("thread").pipe(Argument.withDescription("Thread id.")),
  terminal: Argument.String("terminal").pipe(Argument.withDescription("Terminal id.")),
  measure: Flag.Boolean("measure").pipe(
    Flag.withDescription("Print the echo delay of what you typed when you detach."),
    Flag.withDefault(false),
  ),
}).pipe(
  Command.withDescription(
    "Show a running terminal in this terminal. Ctrl-] detaches; the program keeps running.",
  ),
  Command.withHandler((flags) =>
    withTerminalClient(flags, (client) =>
      attachToTerminal(
        client,
        { threadId: flags.thread, terminalId: flags.terminal },
        flags.measure,
      ),
    ).pipe(reportTerminalErrors),
  ),
);

export const terminalCommand = Command.make("terminal").pipe(
  Command.withDescription("List and attach to terminals on a T3 Code server."),
  Command.withSubcommands([terminalListCommand, terminalAttachCommand]),
);
