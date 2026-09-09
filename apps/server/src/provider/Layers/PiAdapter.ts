import {
  ApprovalRequestId,
  EventId,
  type PiSettings,
  ProviderDriverKind,
  type ProviderRuntimeEvent,
  type ProviderSession,
  ProviderItemId,
  RuntimeItemId,
  RuntimeRequestId,
  TurnId,
  type ThreadId,
} from "@t3tools/contracts";
import { tokenizeCliArgs } from "@t3tools/shared/cliArgs";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import * as Crypto from "effect/Crypto";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as PubSub from "effect/PubSub";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { ChildProcessSpawner } from "effect/unstable/process";

import {
  ProviderAdapterRequestError,
  ProviderAdapterSessionNotFoundError,
  ProviderAdapterValidationError,
  type ProviderAdapterError,
} from "../Errors.ts";
import type {
  ProviderAdapterShape,
  ProviderThreadTurnSnapshot,
} from "../Services/ProviderAdapter.ts";
import { makePiRpcProcess, type PiRpcMessage, type PiRpcProcess } from "../pi/PiRpc.ts";

const PROVIDER = ProviderDriverKind.make("pi");

interface PiResumeCursor {
  readonly schemaVersion: 1;
  readonly sessionId: string;
  readonly sessionFile?: string | undefined;
}

interface ActiveTurn {
  readonly turnId: TurnId;
  readonly assistantItemId: RuntimeItemId;
  readonly reasoningItemId: RuntimeItemId;
  assistantStarted: boolean;
  reasoningStarted: boolean;
  stopReason?: string | undefined;
}

interface PendingUiRequest {
  readonly piRequestId: string;
  readonly method: "select" | "confirm" | "input" | "editor";
}

interface PiSessionContext {
  readonly threadId: ThreadId;
  readonly scope: Scope.Scope;
  readonly rpc: PiRpcProcess;
  readonly turns: ProviderThreadTurnSnapshot[];
  readonly pendingUi: Map<ApprovalRequestId, PendingUiRequest>;
  session: ProviderSession;
  activeTurn?: ActiveTurn | undefined;
  stopped: boolean;
}

export interface PiAdapterOptions {
  readonly instanceId: NonNullable<ProviderSession["providerInstanceId"]>;
  readonly environment: NodeJS.ProcessEnv;
  readonly defaultCwd: string;
  readonly compatibilityExtensionPath: string;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function nonEmptyString(value: unknown): string | undefined {
  return typeof value === "string" ? value.trim() || undefined : undefined;
}

function resumeCursor(value: unknown): PiResumeCursor | undefined {
  if (!isRecord(value) || value.schemaVersion !== 1) return undefined;
  const sessionId = nonEmptyString(value.sessionId);
  const sessionFile = nonEmptyString(value.sessionFile);
  if (!sessionId) return undefined;
  return { schemaVersion: 1, sessionId, ...(sessionFile ? { sessionFile } : {}) };
}

function piModelParts(model: string): { provider: string; modelId: string } | undefined {
  const slash = model.indexOf("/");
  if (slash <= 0 || slash === model.length - 1) return undefined;
  return { provider: model.slice(0, slash), modelId: model.slice(slash + 1) };
}

function textFromToolResult(value: unknown): string {
  if (!isRecord(value) || !Array.isArray(value.content)) return "";
  return value.content
    .flatMap((content) =>
      isRecord(content) && content.type === "text" && typeof content.text === "string"
        ? [content.text]
        : [],
    )
    .join("\n");
}

function toolItemType(name: string): "command_execution" | "file_change" | "dynamic_tool_call" {
  if (name === "bash") return "command_execution";
  if (name === "write" || name === "edit") return "file_change";
  return "dynamic_tool_call";
}

export function piProcessEnvironment(environment: NodeJS.ProcessEnv): NodeJS.ProcessEnv {
  const result = { ...environment };
  delete result.SUPACODE_SURFACE_ID;
  delete result.SUPACODE_SOCKET_PATH;
  return result;
}

export function piRpcSessionArgs(input: {
  readonly settings: PiSettings;
  readonly compatibilityExtensionPath: string;
  readonly resumeCursor?: unknown;
  readonly model?: string | undefined;
  readonly thinking?: string | undefined;
}): ReadonlyArray<string> {
  const cursor = resumeCursor(input.resumeCursor);
  return [
    ...tokenizeCliArgs(input.settings.launchArgs),
    "--mode",
    "rpc",
    "-e",
    input.compatibilityExtensionPath,
    ...(cursor ? ["--session", cursor.sessionFile ?? cursor.sessionId] : []),
    ...(input.model ? ["--model", input.model] : []),
    ...(input.thinking ? ["--thinking", input.thinking] : []),
  ];
}

export const makePiAdapter = Effect.fn("makePiAdapter")(function* (
  settings: PiSettings,
  options: PiAdapterOptions,
): Effect.fn.Return<
  ProviderAdapterShape<ProviderAdapterError>,
  never,
  ChildProcessSpawner.ChildProcessSpawner | Crypto.Crypto | Scope.Scope
> {
  const ownerScope = yield* Scope.Scope;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const crypto = yield* Crypto.Crypto;
  const events = yield* Effect.acquireRelease(
    PubSub.unbounded<ProviderRuntimeEvent>(),
    PubSub.shutdown,
  );
  const sessions = new Map<ThreadId, PiSessionContext>();

  const stamp = Effect.gen(function* () {
    const eventId = yield* crypto.randomUUIDv4.pipe(Effect.orDie);
    return {
      eventId: EventId.make(eventId),
      provider: PROVIDER,
      providerInstanceId: options.instanceId,
      createdAt: DateTime.formatIso(yield* DateTime.now),
    };
  });
  const emit = (event: Omit<ProviderRuntimeEvent, "eventId" | "provider" | "providerInstanceId" | "createdAt">) =>
    Effect.gen(function* () {
      yield* PubSub.publish(events, { ...(yield* stamp), ...event } as ProviderRuntimeEvent);
    });

  const requireSession = Effect.fn("PiAdapter.requireSession")(function* (threadId: ThreadId) {
    const context = sessions.get(threadId);
    if (context) return context;
    return yield* new ProviderAdapterSessionNotFoundError({ provider: PROVIDER, threadId });
  });

  const completeItem = (context: PiSessionContext, itemId: RuntimeItemId, itemType: "assistant_message" | "reasoning") =>
    emit({
      type: "item.completed",
      threadId: context.threadId,
      turnId: context.activeTurn?.turnId,
      itemId,
      payload: { itemType, status: "completed" },
    });

  const settleTurn = (
    context: PiSessionContext,
    state: "completed" | "failed" | "cancelled",
    errorMessage?: string,
  ) =>
    Effect.gen(function* () {
      const active = context.activeTurn;
      if (!active) return;
      if (active.assistantStarted) yield* completeItem(context, active.assistantItemId, "assistant_message");
      if (active.reasoningStarted) yield* completeItem(context, active.reasoningItemId, "reasoning");
      context.turns.push({ id: active.turnId, items: [] });
      context.activeTurn = undefined;
      context.session = {
        ...context.session,
        status: state === "failed" ? "error" : "ready",
        activeTurnId: undefined,
        updatedAt: DateTime.formatIso(yield* DateTime.now),
        ...(errorMessage ? { lastError: errorMessage } : { lastError: undefined }),
      };
      yield* emit({
        type: "turn.completed",
        threadId: context.threadId,
        turnId: active.turnId,
        payload: {
          state,
          ...(active.stopReason ? { stopReason: active.stopReason } : {}),
          ...(errorMessage ? { errorMessage } : {}),
        },
      });
    });

  const cancelPendingUi = (context: PiSessionContext) =>
    Effect.forEach(
      [...context.pendingUi.values()],
      (request) =>
        context.rpc.send({
          type: "extension_ui_response",
          id: request.piRequestId,
          cancelled: true,
        }).pipe(Effect.ignore),
      { discard: true },
    ).pipe(Effect.tap(() => Effect.sync(() => context.pendingUi.clear())));

  const emitDialog = (context: PiSessionContext, message: PiRpcMessage) =>
    Effect.gen(function* () {
      const piRequestId = nonEmptyString(message.id);
      const method = message.method;
      if (
        !piRequestId ||
        (method !== "select" && method !== "confirm" && method !== "input" && method !== "editor")
      ) return;
      const requestId = ApprovalRequestId.make(`pi:${piRequestId}`);
      context.pendingUi.set(requestId, { piRequestId, method });
      const title = nonEmptyString(message.title) ?? "Pi question";
      const question =
        method === "confirm"
          ? nonEmptyString(message.message) ?? title
          : method === "input"
            ? nonEmptyString(message.placeholder) ?? title
            : method === "editor"
              ? nonEmptyString(message.prefill) ?? title
              : title;
      const choices =
        method === "select" && Array.isArray(message.options)
          ? message.options.flatMap((option) =>
              typeof option === "string"
                ? [{ label: option, description: "", value: option }]
                : [],
            )
          : method === "confirm"
            ? [
                { label: "Yes", description: "", value: "true" },
                { label: "No", description: "", value: "false" },
              ]
            : [];
      yield* emit({
        type: "user-input.requested",
        threadId: context.threadId,
        turnId: context.activeTurn?.turnId,
        requestId: RuntimeRequestId.make(requestId),
        payload: {
          questions: [
            {
              id: method === "confirm" ? "confirmed" : "value",
              header: title,
              question,
              options: choices,
              allowCustomAnswer: method === "input" || method === "editor",
            },
          ],
        },
      });
    });

  const handleMessage = (context: PiSessionContext, message: PiRpcMessage) =>
    Effect.gen(function* () {
      const active = context.activeTurn;
      if (message.type === "extension_ui_request") {
        const method = message.method;
        if (method === "notify" && message.notifyType === "error") {
          const text = nonEmptyString(message.message);
          if (text) {
            yield* emit({
              type: "runtime.warning",
              threadId: context.threadId,
              turnId: active?.turnId,
              payload: { message: text },
            });
          }
          return;
        }
        yield* emitDialog(context, message);
        return;
      }
      if (!active) return;

      if (message.type === "message_update" && isRecord(message.assistantMessageEvent)) {
        const update = message.assistantMessageEvent;
        const delta = typeof update.delta === "string" ? update.delta : "";
        if (update.type === "text_delta" && delta) {
          if (!active.assistantStarted) {
            active.assistantStarted = true;
            yield* emit({
              type: "item.started",
              threadId: context.threadId,
              turnId: active.turnId,
              itemId: active.assistantItemId,
              payload: { itemType: "assistant_message", status: "inProgress" },
            });
          }
          yield* emit({
            type: "content.delta",
            threadId: context.threadId,
            turnId: active.turnId,
            itemId: active.assistantItemId,
            payload: { streamKind: "assistant_text", delta },
          });
        }
        if (update.type === "thinking_delta" && delta) {
          if (!active.reasoningStarted) {
            active.reasoningStarted = true;
            yield* emit({
              type: "item.started",
              threadId: context.threadId,
              turnId: active.turnId,
              itemId: active.reasoningItemId,
              payload: { itemType: "reasoning", status: "inProgress" },
            });
          }
          yield* emit({
            type: "content.delta",
            threadId: context.threadId,
            turnId: active.turnId,
            itemId: active.reasoningItemId,
            payload: { streamKind: "reasoning_text", delta },
          });
        }
        return;
      }

      if (message.type === "tool_execution_start") {
        const toolCallId = nonEmptyString(message.toolCallId);
        const toolName = nonEmptyString(message.toolName) ?? "tool";
        if (!toolCallId) return;
        yield* emit({
          type: "item.started",
          threadId: context.threadId,
          turnId: active.turnId,
          itemId: RuntimeItemId.make(toolCallId),
          providerRefs: { providerItemId: ProviderItemId.make(toolCallId) },
          payload: {
            itemType: toolItemType(toolName),
            status: "inProgress",
            title: toolName,
            ...(message.args !== undefined ? { data: message.args } : {}),
          },
        });
        return;
      }

      if (message.type === "tool_execution_update") {
        const toolCallId = nonEmptyString(message.toolCallId);
        const text = textFromToolResult(message.partialResult);
        if (!toolCallId || !text) return;
        yield* emit({
          type: "item.updated",
          threadId: context.threadId,
          turnId: active.turnId,
          itemId: RuntimeItemId.make(toolCallId),
          payload: {
            itemType: toolItemType(nonEmptyString(message.toolName) ?? "tool"),
            status: "inProgress",
            detail: text,
          },
        });
        return;
      }

      if (message.type === "tool_execution_end") {
        const toolCallId = nonEmptyString(message.toolCallId);
        if (!toolCallId) return;
        const failed = message.isError === true;
        const detail = textFromToolResult(message.result);
        yield* emit({
          type: "item.completed",
          threadId: context.threadId,
          turnId: active.turnId,
          itemId: RuntimeItemId.make(toolCallId),
          payload: {
            itemType: toolItemType(nonEmptyString(message.toolName) ?? "tool"),
            status: failed ? "failed" : "completed",
            ...(detail ? { detail } : {}),
          },
        });
        return;
      }

      if (message.type === "message_end" && isRecord(message.message)) {
        active.stopReason = nonEmptyString(message.message.stopReason);
        return;
      }

      if (message.type === "agent_settled") {
        const failed = active.stopReason === "error";
        const cancelled = active.stopReason === "aborted";
        yield* settleTurn(
          context,
          failed ? "failed" : cancelled ? "cancelled" : "completed",
          failed ? "Pi ended the turn with an error." : undefined,
        );
      }
    });

  const handleProcessEvent = (context: PiSessionContext, event: import("../pi/PiRpc.ts").PiRpcProcessEvent) =>
    Effect.gen(function* () {
      if (event.type === "message") return yield* handleMessage(context, event.message);
      if (context.stopped) return;
      const detail =
        event.type === "protocol_error"
          ? `Pi RPC protocol error: ${event.detail}`
          : `Pi RPC process exited with code ${event.exitCode}.`;
      yield* emit({
        type: "runtime.error",
        threadId: context.threadId,
        turnId: context.activeTurn?.turnId,
        payload: { message: detail, class: "transport_error" },
      });
      yield* settleTurn(context, "failed", detail);
      context.session = {
        ...context.session,
        status: "error",
        updatedAt: DateTime.formatIso(yield* DateTime.now),
        lastError: detail,
      };
      context.stopped = true;
      sessions.delete(context.threadId);
      yield* emit({
        type: "session.exited",
        threadId: context.threadId,
        payload: { reason: detail, recoverable: true, exitKind: "error" },
      });
      yield* Scope.close(context.scope, Exit.void).pipe(Effect.forkIn(ownerScope));
    });

  const startSession: ProviderAdapterShape<ProviderAdapterError>["startSession"] = (input) =>
    Effect.gen(function* () {
      if (sessions.has(input.threadId)) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "startSession",
          issue: "A Pi session is already active for this thread.",
        });
      }
      if (input.modelSelection && input.modelSelection.instanceId !== options.instanceId) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "startSession",
          issue: "The selected model belongs to another provider instance.",
        });
      }
      const cwd = input.cwd ?? options.defaultCwd;
      const sessionScope = yield* Scope.make("sequential");
      const rpc = yield* makePiRpcProcess({
        binaryPath: settings.binaryPath,
        args: piRpcSessionArgs({
          settings,
          compatibilityExtensionPath: options.compatibilityExtensionPath,
          resumeCursor: input.resumeCursor,
          model: input.modelSelection?.model,
          thinking: getModelSelectionStringOptionValue(input.modelSelection, "reasoningEffort"),
        }),
        cwd,
        env: piProcessEnvironment(options.environment),
      }).pipe(
        Effect.provideService(Scope.Scope, sessionScope),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        Effect.tapError(() => Scope.close(sessionScope, Exit.void)),
      );
      const stateResponse = yield* rpc.request({ type: "get_state" }).pipe(
        Effect.tapError(() => Scope.close(sessionScope, Exit.void)),
      );
      const data = isRecord(stateResponse.data) ? stateResponse.data : {};
      const sessionId = nonEmptyString(data.sessionId);
      if (!sessionId) {
        yield* Scope.close(sessionScope, Exit.void);
        return yield* new ProviderAdapterRequestError({
          provider: PROVIDER,
          method: "get_state",
          detail: "Pi did not return a native session id.",
        });
      }
      const sessionFile = nonEmptyString(data.sessionFile);
      const cursor: PiResumeCursor = {
        schemaVersion: 1,
        sessionId,
        ...(sessionFile ? { sessionFile } : {}),
      };
      const createdAt = DateTime.formatIso(yield* DateTime.now);
      const session: ProviderSession = {
        provider: PROVIDER,
        providerInstanceId: options.instanceId,
        status: "ready",
        runtimeMode: input.runtimeMode,
        cwd,
        model: input.modelSelection?.model ??
          (isRecord(data.model) && nonEmptyString(data.model.provider) && nonEmptyString(data.model.id)
            ? `${String(data.model.provider)}/${String(data.model.id)}`
            : undefined),
        threadId: input.threadId,
        resumeCursor: cursor,
        createdAt,
        updatedAt: createdAt,
      };
      const context: PiSessionContext = {
        threadId: input.threadId,
        scope: sessionScope,
        rpc,
        turns: [],
        pendingUi: new Map(),
        session,
        stopped: false,
      };
      sessions.set(input.threadId, context);
      yield* Stream.runForEach(rpc.events, (event) => handleProcessEvent(context, event)).pipe(
        Effect.catchCause((cause) =>
          handleProcessEvent(context, { type: "protocol_error", detail: String(cause) }),
        ),
        Effect.forkIn(sessionScope),
      );
      yield* emit({
        type: "session.started",
        threadId: input.threadId,
        payload: { message: "Pi RPC session started", resume: cursor },
      });
      yield* emit({
        type: "thread.started",
        threadId: input.threadId,
        payload: { providerThreadId: sessionId },
      });
      return session;
    });

  const sendTurn: ProviderAdapterShape<ProviderAdapterError>["sendTurn"] = (input) =>
    Effect.gen(function* () {
      const context = yield* requireSession(input.threadId);
      if (context.activeTurn) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "sendTurn",
          issue: "Pi is already running a turn for this thread.",
        });
      }
      if (!input.input) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "sendTurn",
          issue: "Pi requires a text prompt.",
        });
      }
      if (input.attachments && input.attachments.length > 0) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "sendTurn",
          issue: "Pi attachments are not supported by this early access adapter.",
        });
      }
      if (input.modelSelection && input.modelSelection.instanceId !== options.instanceId) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "sendTurn",
          issue: "The selected model belongs to another provider instance.",
        });
      }
      const selectedModel = input.modelSelection?.model;
      if (selectedModel && selectedModel !== context.session.model) {
        const model = piModelParts(selectedModel);
        if (!model) {
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "sendTurn",
            issue: "Pi model ids must use the provider/model format.",
          });
        }
        yield* context.rpc.request({ type: "set_model", ...model });
        context.session = { ...context.session, model: selectedModel };
      }
      const thinking = getModelSelectionStringOptionValue(input.modelSelection, "reasoningEffort");
      if (thinking) yield* context.rpc.request({ type: "set_thinking_level", level: thinking });
      const id = yield* crypto.randomUUIDv4.pipe(Effect.orDie);
      const turnId = TurnId.make(id);
      context.activeTurn = {
        turnId,
        assistantItemId: RuntimeItemId.make(`${id}:assistant`),
        reasoningItemId: RuntimeItemId.make(`${id}:reasoning`),
        assistantStarted: false,
        reasoningStarted: false,
      };
      context.session = {
        ...context.session,
        status: "running",
        activeTurnId: turnId,
        updatedAt: DateTime.formatIso(yield* DateTime.now),
      };
      yield* emit({
        type: "turn.started",
        threadId: input.threadId,
        turnId,
        payload: context.session.model ? { model: context.session.model } : {},
      });
      yield* context.rpc.request({ type: "prompt", message: input.input }).pipe(
        Effect.tapError((cause) => settleTurn(context, "failed", cause.message)),
      );
      return {
        threadId: input.threadId,
        turnId,
        ...(context.session.resumeCursor !== undefined
          ? { resumeCursor: context.session.resumeCursor }
          : {}),
      };
    });

  const interruptTurn: ProviderAdapterShape<ProviderAdapterError>["interruptTurn"] = (threadId, turnId) =>
    Effect.gen(function* () {
      const context = yield* requireSession(threadId);
      const active = context.activeTurn;
      if (!active || (turnId && turnId !== active.turnId)) return;
      yield* context.rpc.request({ type: "clear_queue" }).pipe(Effect.ignore);
      yield* cancelPendingUi(context);
      yield* context.rpc.request({ type: "abort" }).pipe(Effect.ignore);
      yield* emit({
        type: "turn.aborted",
        threadId,
        turnId: active.turnId,
        payload: { reason: "Cancelled by user" },
      });
      context.activeTurn = undefined;
      context.session = {
        ...context.session,
        status: "ready",
        activeTurnId: undefined,
        updatedAt: DateTime.formatIso(yield* DateTime.now),
      };
    });

  const respondToUserInput: ProviderAdapterShape<ProviderAdapterError>["respondToUserInput"] = (
    threadId,
    requestId,
    answers,
  ) =>
    Effect.gen(function* () {
      const context = yield* requireSession(threadId);
      const pending = context.pendingUi.get(requestId);
      if (!pending) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "respondToUserInput",
          issue: `Unknown Pi UI request '${requestId}'.`,
        });
      }
      const answerKey = pending.method === "confirm" ? "confirmed" : "value";
      const answer = answers[answerKey];
      const response: PiRpcMessage =
        answer === undefined || answer === null || answer === ""
          ? { type: "extension_ui_response", id: pending.piRequestId, cancelled: true }
          : pending.method === "confirm"
            ? {
                type: "extension_ui_response",
                id: pending.piRequestId,
                confirmed: answer === true || answer === "true" || answer === "Yes",
              }
            : {
                type: "extension_ui_response",
                id: pending.piRequestId,
                value: Array.isArray(answer) ? String(answer[0] ?? "") : String(answer),
              };
      yield* context.rpc.send(response);
      context.pendingUi.delete(requestId);
      yield* emit({
        type: "user-input.resolved",
        threadId,
        turnId: context.activeTurn?.turnId,
        requestId: RuntimeRequestId.make(requestId),
        payload: { answers },
      });
    });

  const stopSession = (threadId: ThreadId) =>
    Effect.gen(function* () {
      const context = yield* requireSession(threadId);
      if (context.stopped) return;
      context.stopped = true;
      if (context.activeTurn) {
        yield* context.rpc.request({ type: "clear_queue" }).pipe(Effect.ignore);
        yield* context.rpc.request({ type: "abort" }).pipe(Effect.ignore);
      }
      yield* cancelPendingUi(context);
      yield* context.rpc.close;
      yield* Scope.close(context.scope, Exit.void);
      sessions.delete(threadId);
      context.session = {
        ...context.session,
        status: "closed",
        activeTurnId: undefined,
        updatedAt: DateTime.formatIso(yield* DateTime.now),
      };
      yield* emit({
        type: "session.exited",
        threadId,
        payload: { exitKind: "graceful", recoverable: true },
      });
    });

  yield* Effect.addFinalizer(() =>
    Effect.forEach([...sessions.keys()], stopSession, { discard: true }).pipe(Effect.ignore),
  );

  return {
    provider: PROVIDER,
    capabilities: { sessionModelSwitch: "in-session", supportsConversationRollback: false },
    startSession,
    sendTurn,
    interruptTurn,
    respondToRequest: (threadId, requestId) =>
      Effect.fail(
        new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "respondToRequest",
          issue: `Pi uses native policy for approval request '${requestId}' on '${threadId}'.`,
        }),
      ),
    respondToUserInput,
    stopSession,
    listSessions: () => Effect.sync(() => [...sessions.values()].map((context) => context.session)),
    hasSession: (threadId) => Effect.sync(() => sessions.has(threadId)),
    readThread: (threadId) =>
      requireSession(threadId).pipe(
        Effect.map((context) => ({ threadId, turns: [...context.turns] })),
      ),
    rollbackThread: (_threadId, _numTurns) =>
      Effect.fail(
        new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "rollbackThread",
          issue: "Pi conversation rewind is not supported. Start a new thread instead.",
        }),
      ),
    stopAll: () =>
      Effect.forEach([...sessions.keys()], stopSession, { discard: true }).pipe(Effect.ignore),
    streamEvents: Stream.fromPubSub(events),
  } satisfies ProviderAdapterShape<ProviderAdapterError>;
});
