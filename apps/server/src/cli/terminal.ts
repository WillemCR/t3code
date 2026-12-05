import {
  AuthTerminalOperateScope,
  AuthTerminalReadScope,
  chunkTerminalWrite,
  WS_METHODS,
  type TerminalAttachStreamEvent,
  type TerminalSummary,
} from "@t3tools/contracts";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { Argument, Command, Flag } from "effect/cli";
import { StringDecoder } from "node:string_decoder";

import { projectLocationFlags } from "./config.ts";
import { splitTerminalReplies } from "./terminalReplies.ts";
import {
  describeCause,
  reportServerRpcErrors,
  ServerRpcCliError,
  withServerRpc,
  type ServerRpcClient,
} from "./serverRpc.ts";

/** Ctrl-] leaves the terminal running and ends this client, as in telnet. */
const DETACH_BYTE = 0x1d;
const CLEAR_SCREEN = "\x1b[H\x1b[2J\x1b[3J";
const TOKEN_ENV = "T3CODE_TERMINAL_TOKEN";

const originFlag = Flag.String("origin").pipe(
  Flag.withDescription(
    `Server to connect to, e.g. https://host:3773. Reads a bearer token with terminal scopes from ${TOKEN_ENV}. Defaults to the server running on this machine.`,
  ),
  Flag.optional,
);

const terminalFlags = { ...projectLocationFlags, origin: originFlag } as const;

const withTerminalClient = <A, E, R>(
  flags: { readonly baseDir: Option.Option<string>; readonly origin: Option.Option<string> },
  run: (client: ServerRpcClient) => Effect.Effect<A, E, R>,
) =>
  withServerRpc(
    {
      ...flags,
      tokenEnv: TOKEN_ENV,
      scopes: [AuthTerminalReadScope, AuthTerminalOperateScope],
      label: "t3 terminal",
    },
    run,
  );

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
    ).pipe(reportServerRpcErrors),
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
  client: ServerRpcClient,
  target: { readonly threadId: string; readonly terminalId: string },
  measure: boolean,
) {
  const stdin = process.stdin;
  const stdout = process.stdout;
  if (!stdin.isTTY || !stdout.isTTY) {
    return yield* new ServerRpcCliError({ detail: "t3 terminal attach needs a terminal." });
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
        new ServerRpcCliError({
          detail: `Terminal ${target.threadId}/${target.terminalId}: ${describeCause(cause)}`,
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
        splitTerminalReplies(text).flatMap(({ data, reply }) =>
          chunkTerminalWrite(data).map((part) => ({ data: part, reply })),
        ),
        ({ data, reply }) => {
          if (!reply) echo.sent();
          return client[WS_METHODS.terminalWrite]({ ...target, data, ...(reply ? { reply } : {}) });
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
    ).pipe(reportServerRpcErrors),
  ),
);

export const terminalCommand = Command.make("terminal").pipe(
  Command.withDescription("List and attach to terminals on a T3 Code server."),
  Command.withSubcommands([terminalListCommand, terminalAttachCommand]),
);
