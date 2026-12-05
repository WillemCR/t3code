import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  ProjectId,
  ThreadId,
  WS_METHODS,
  type ThreadHandoffOption,
} from "@t3tools/contracts";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { Argument, Command, Flag } from "effect/cli";

import { projectLocationFlags } from "./config.ts";
import {
  describeCause,
  reportServerRpcErrors,
  ServerRpcCliError,
  withServerRpc,
} from "./serverRpc.ts";

const TOKEN_ENV = "T3CODE_THREAD_TOKEN";
const decodeThreadId = Schema.decodeUnknownEffect(ThreadId);
const decodeProjectId = Schema.decodeUnknownEffect(ProjectId);
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

const failWith = (prefix: string) => (cause: unknown) =>
  new ServerRpcCliError({ detail: `${prefix}: ${describeCause(cause)}` });

const formatOption = (option: ThreadHandoffOption) =>
  [option.environmentId, option.label, option.reason ?? "ready"].join("\t");

/** `--to` names a destination by environment id or by its label. */
const pickDestination = (options: ReadonlyArray<ThreadHandoffOption>, to: string) => {
  const wanted = to.trim().toLowerCase();
  const matches = options.filter(
    (option) => option.environmentId === to.trim() || option.label.toLowerCase() === wanted,
  );
  if (matches.length === 1) return Effect.succeed(matches[0]!);
  const known = options.map((option) => option.label).join(", ") || "none";
  return Effect.fail(
    new ServerRpcCliError({
      detail:
        matches.length === 0
          ? `No linked environment is called '${to}'. Linked: ${known}.`
          : `Several linked environments are called '${to}'; use its environment id.`,
    }),
  );
};

export const threadMoveCommand = Command.make("move", {
  ...projectLocationFlags,
  thread: Argument.String("thread").pipe(Argument.withDescription("Thread id.")),
  to: Flag.String("to").pipe(
    Flag.withDescription(
      "Linked environment to move it to, by label or id. Without it, lists where it can go.",
    ),
    Flag.optional,
  ),
  project: Flag.String("project").pipe(
    Flag.withDescription("Project there, when more than one has this thread's repository."),
    Flag.optional,
  ),
  json: Flag.Boolean("json").pipe(Flag.withDescription("Print JSON."), Flag.withDefault(false)),
  origin: Flag.String("origin").pipe(
    Flag.withDescription(
      `Server the thread is on, e.g. https://host:3773. Reads a bearer token with orchestration scopes from ${TOKEN_ENV}. Defaults to the server running on this machine.`,
    ),
    Flag.optional,
  ),
}).pipe(
  Command.withDescription(
    "Move an idle thread, with its uncommitted work, to a linked environment. Exits 0 once it arrived.",
  ),
  Command.withHandler((flags) =>
    withServerRpc(
      {
        baseDir: flags.baseDir,
        origin: flags.origin,
        tokenEnv: TOKEN_ENV,
        scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
        label: "t3 thread move",
      },
      Effect.fn("cli.thread.move")(function* (client) {
        const threadId = yield* decodeThreadId(flags.thread.trim()).pipe(
          Effect.mapError(
            () => new ServerRpcCliError({ detail: `'${flags.thread}' is not a thread id.` }),
          ),
        );
        const { options } = yield* client[WS_METHODS.threadHandoffOptions]({ threadId }).pipe(
          Effect.mapError(failWith(`Thread ${threadId}`)),
        );
        if (Option.isNone(flags.to)) {
          return yield* flags.json
            ? Console.log(encodeJson(options))
            : Effect.forEach(options, (option) => Console.log(formatOption(option)), {
                discard: true,
              });
        }
        const destination = yield* pickDestination(options, flags.to.value);
        const requested = Option.getOrUndefined(flags.project);
        const projectId =
          requested === undefined
            ? (destination.projectId ?? undefined)
            : yield* decodeProjectId(requested.trim()).pipe(
                Effect.mapError(
                  () => new ServerRpcCliError({ detail: `'${requested}' is not a project id.` }),
                ),
              );
        if (projectId === undefined) {
          return yield* new ServerRpcCliError({
            detail: `Cannot move to ${destination.label}: ${destination.reason ?? "no project there."}`,
          });
        }
        const handoff = yield* client[WS_METHODS.threadHandoffStart]({
          threadId,
          environmentId: destination.environmentId,
          projectId,
        }).pipe(Effect.mapError(failWith(`Moving ${threadId} to ${destination.label}`)));
        if (flags.json) yield* Console.log(encodeJson(handoff));
        switch (handoff.state) {
          case "departed":
            if (!flags.json) {
              yield* Console.log(
                `Moved to ${handoff.label}; it continues there as thread ${handoff.threadId}.`,
              );
            }
            return;
          case "failed":
            return yield* new ServerRpcCliError({
              detail: `Moving ${threadId} to ${handoff.label} failed: ${handoff.lastError}`,
            });
          case "pending":
          case "departing":
            return yield* new ServerRpcCliError({
              detail: `The move to ${handoff.label} is still ${handoff.state}; T3 Code finishes it in the background.`,
            });
        }
      }),
    ).pipe(reportServerRpcErrors),
  ),
);
