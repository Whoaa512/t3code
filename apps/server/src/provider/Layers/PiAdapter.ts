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
	RuntimeTaskId,
	TurnId,
	type ThreadId,
	type ThreadTokenUsageSnapshot,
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

type BlockItemType = "assistant_message" | "reasoning";

interface ContentBlock {
	readonly itemId: RuntimeItemId;
	readonly itemType: BlockItemType;
	started: boolean;
}

type ToolItemType =
	| "command_execution"
	| "file_change"
	| "dynamic_tool_call"
	| "collab_agent_tool_call";

interface SubagentTaskState {
	readonly taskId: RuntimeTaskId;
	lastDescription?: string | undefined;
	done: boolean;
}

interface ToolState {
	readonly itemType: ToolItemType;
	readonly title: string;
	readonly toolName: string;
	args: Record<string, unknown>;
	started: boolean;
	lastOutput?: string | undefined;
	tasks?: Map<number, SubagentTaskState> | undefined;
}

interface ActiveTurn {
	readonly turnId: TurnId;
	readonly blocks: Map<string, ContentBlock>;
	readonly tools: Map<string, ToolState>;
	assistantMessageOrdinal: number;
	agentStarted: boolean;
	stopReason?: string | undefined;
	errorMessage?: string | undefined;
}

interface PendingUiRequest {
	readonly piRequestId: string;
	readonly method: "select" | "confirm" | "input" | "editor";
}

interface PiMessageUsage {
	readonly input: number;
	readonly cachedInput: number;
	readonly output: number;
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
	contextWindow?: number | undefined;
	lifetimeTokens: number;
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

function nonNegativeInt(value: unknown): number {
	return typeof value === "number" && Number.isFinite(value) && value > 0 ? Math.floor(value) : 0;
}

function modelContextWindow(model: unknown): number | undefined {
	if (!isRecord(model)) return undefined;
	const contextWindow = nonNegativeInt(model.contextWindow);
	return contextWindow > 0 ? contextWindow : undefined;
}

/**
 * Pi reports `input` excluding cache traffic; everything the model read this
 * call is input + cacheRead + cacheWrite, and only cacheRead was served cached.
 */
function messageUsage(value: unknown): PiMessageUsage | undefined {
	if (!isRecord(value)) return undefined;
	const cacheRead = nonNegativeInt(value.cacheRead);
	const input = nonNegativeInt(value.input) + cacheRead + nonNegativeInt(value.cacheWrite);
	const output = nonNegativeInt(value.output);
	if (input + output === 0) return undefined;
	return { input, cachedInput: cacheRead, output };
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

const MAX_TOOL_OUTPUT_CHARS = 4000;
const MAX_TOOL_INPUT_SUMMARY_CHARS = 200;
const MAX_SUBAGENT_SUMMARY_CHARS = 300;
const SUBAGENT_TOOL = "subagent";

function toolItemType(name: string): ToolItemType {
	if (name === "bash") return "command_execution";
	if (name === "write" || name === "edit") return "file_change";
	if (name === SUBAGENT_TOOL) return "collab_agent_tool_call";
	return "dynamic_tool_call";
}

function titleForTool(name: string): string {
	if (name === "bash") return "Command run";
	if (name === "write" || name === "edit") return "File change";
	if (name === "read") return "Read file";
	if (name === SUBAGENT_TOOL) return "Subagent task";
	return name;
}

function truncate(text: string, max: number): string {
	return text.length > max ? `${text.slice(0, max)}…` : text;
}

interface SubagentMember {
	readonly agent: string;
	readonly task: string | undefined;
}

/** Members declared by the subagent tool's args: single `{agent, task}`, `tasks[]`, or `chain[]`. */
function subagentMembers(args: Record<string, unknown>): ReadonlyArray<SubagentMember> {
	const list = Array.isArray(args.tasks)
		? args.tasks
		: Array.isArray(args.chain)
			? args.chain
			: [args];
	return list.flatMap((entry) => {
		if (!isRecord(entry)) return [];
		const agent = nonEmptyString(entry.agent);
		return agent ? [{ agent, task: nonEmptyString(entry.task) }] : [];
	});
}

function subagentResults(value: unknown): ReadonlyArray<Record<string, unknown>> {
	if (!isRecord(value) || !isRecord(value.details) || !Array.isArray(value.details.results)) {
		return [];
	}
	return value.details.results.filter(isRecord);
}

/** Bounded progress line: last assistant text block, else a turn count. Never forwards messages. */
function subagentProgress(result: Record<string, unknown>): string | undefined {
	const messages = Array.isArray(result.messages) ? result.messages : [];
	for (let i = messages.length - 1; i >= 0; i--) {
		const message = messages[i];
		if (!isRecord(message) || message.role !== "assistant" || !Array.isArray(message.content)) {
			continue;
		}
		for (let j = message.content.length - 1; j >= 0; j--) {
			const block = message.content[j];
			if (!isRecord(block) || block.type !== "text") continue;
			const text = nonEmptyString(block.text);
			if (text) return truncate(text, MAX_SUBAGENT_SUMMARY_CHARS);
		}
	}
	const turns = isRecord(result.usage) ? result.usage.turns : undefined;
	return typeof turns === "number" && turns > 0 ? `${turns} turns` : undefined;
}

function subagentFailed(result: Record<string, unknown> | undefined): boolean {
	if (!result) return true;
	return result.exitCode !== 0 || result.stopReason === "error" || result.stopReason === "aborted";
}

function toolInputSummary(name: string, args: Record<string, unknown>): string | undefined {
	if (name === "bash") return nonEmptyString(args.command);
	if (name === "read" || name === "write" || name === "edit") return nonEmptyString(args.path);
	if (Object.keys(args).length === 0) return undefined;
	return truncate(JSON.stringify(args), MAX_TOOL_INPUT_SUMMARY_CHARS);
}

function toolData(tool: ToolState) {
	return { toolName: tool.toolName, item: { input: tool.args } };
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
		"--mode",
		"rpc",
		"-e",
		input.compatibilityExtensionPath,
		...tokenizeCliArgs(input.settings.launchArgs),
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
	const emit = (
		event: Omit<ProviderRuntimeEvent, "eventId" | "provider" | "providerInstanceId" | "createdAt">,
	) =>
		Effect.gen(function* () {
			yield* PubSub.publish(events, { ...(yield* stamp), ...event } as ProviderRuntimeEvent);
		});

	const requireSession = Effect.fn("PiAdapter.requireSession")(function* (threadId: ThreadId) {
		const context = sessions.get(threadId);
		if (context) return context;
		return yield* new ProviderAdapterSessionNotFoundError({ provider: PROVIDER, threadId });
	});

	const completeBlock = (context: PiSessionContext, active: ActiveTurn, block: ContentBlock) =>
		emit({
			type: "item.completed",
			threadId: context.threadId,
			turnId: active.turnId,
			itemId: block.itemId,
			payload: { itemType: block.itemType, status: "completed" },
		});

	const blockFor = (active: ActiveTurn, itemType: BlockItemType, contentIndex: unknown) => {
		const key = `${active.assistantMessageOrdinal}:${typeof contentIndex === "number" ? contentIndex : "?"}`;
		const existing = active.blocks.get(key);
		if (existing) return { key, block: existing };
		const block: ContentBlock = {
			itemId: RuntimeItemId.make(`${active.turnId}:${key}`),
			itemType,
			started: false,
		};
		active.blocks.set(key, block);
		return { key, block };
	};

	const appendBlockDelta = (
		context: PiSessionContext,
		active: ActiveTurn,
		block: ContentBlock,
		delta: string,
	) =>
		Effect.gen(function* () {
			if (!block.started) {
				block.started = true;
				yield* emit({
					type: "item.started",
					threadId: context.threadId,
					turnId: active.turnId,
					itemId: block.itemId,
					payload: { itemType: block.itemType, status: "inProgress" },
				});
			}
			yield* emit({
				type: "content.delta",
				threadId: context.threadId,
				turnId: active.turnId,
				itemId: block.itemId,
				payload: {
					streamKind: block.itemType === "reasoning" ? "reasoning_text" : "assistant_text",
					delta,
				},
			});
		});

	const toolFor = (active: ActiveTurn, toolCallId: string, toolName: string) => {
		const existing = active.tools.get(toolCallId);
		if (existing) return existing;
		const tool: ToolState = {
			itemType: toolItemType(toolName),
			title: titleForTool(toolName),
			toolName,
			args: {},
			started: false,
		};
		active.tools.set(toolCallId, tool);
		return tool;
	};

	const subagentTask = (
		context: PiSessionContext,
		active: ActiveTurn,
		toolCallId: string,
		tool: ToolState,
		index: number,
		member: SubagentMember,
	) =>
		Effect.gen(function* () {
			tool.tasks ??= new Map();
			const existing = tool.tasks.get(index);
			if (existing) return existing;
			const task: SubagentTaskState = {
				taskId: RuntimeTaskId.make(`${toolCallId}:${index}`),
				done: false,
			};
			tool.tasks.set(index, task);
			yield* emit({
				type: "task.started",
				threadId: context.threadId,
				turnId: active.turnId,
				payload: {
					taskId: task.taskId,
					taskType: SUBAGENT_TOOL,
					toolUseId: toolCallId,
					title: member.agent,
					agentIndex: index,
					...(member.task
						? { description: truncate(member.task, MAX_SUBAGENT_SUMMARY_CHARS) }
						: {}),
				},
			});
			return task;
		});

	const startSubagentTasks = (
		context: PiSessionContext,
		active: ActiveTurn,
		toolCallId: string,
		tool: ToolState,
	) =>
		Effect.forEach(
			tool.toolName === SUBAGENT_TOOL ? subagentMembers(tool.args) : [],
			(member, index) => subagentTask(context, active, toolCallId, tool, index, member),
			{ discard: true },
		);

	const progressSubagentTasks = (
		context: PiSessionContext,
		active: ActiveTurn,
		toolCallId: string,
		tool: ToolState,
		partialResult: unknown,
	) =>
		Effect.forEach(
			subagentResults(partialResult),
			(result, index) =>
				Effect.gen(function* () {
					const task = yield* subagentTask(context, active, toolCallId, tool, index, {
						agent: nonEmptyString(result.agent) ?? `agent ${index}`,
						task: nonEmptyString(result.task),
					});
					const description = subagentProgress(result);
					if (task.done || !description || description === task.lastDescription) return;
					task.lastDescription = description;
					yield* emit({
						type: "task.progress",
						threadId: context.threadId,
						turnId: active.turnId,
						payload: {
							taskId: task.taskId,
							description,
							taskType: SUBAGENT_TOOL,
							toolUseId: toolCallId,
							agentIndex: index,
						},
					});
				}),
			{ discard: true },
		);

	const completeSubagentTasks = (
		context: PiSessionContext,
		active: ActiveTurn,
		toolCallId: string,
		tool: ToolState,
		result: unknown,
	) =>
		Effect.gen(function* () {
			if (!tool.tasks) return;
			const results = subagentResults(result);
			for (const [index, task] of tool.tasks) {
				if (task.done) continue;
				task.done = true;
				const member = results[index];
				const summary = member ? subagentProgress(member) : undefined;
				yield* emit({
					type: "task.completed",
					threadId: context.threadId,
					turnId: active.turnId,
					payload: {
						taskId: task.taskId,
						status:
							result === undefined ? "stopped" : subagentFailed(member) ? "failed" : "completed",
						taskType: SUBAGENT_TOOL,
						toolUseId: toolCallId,
						agentIndex: index,
						...(summary ? { summary } : {}),
					},
				});
			}
		});

	const startTool = (
		context: PiSessionContext,
		active: ActiveTurn,
		toolCallId: string,
		tool: ToolState,
	) =>
		Effect.gen(function* () {
			tool.started = true;
			const detail = toolInputSummary(tool.toolName, tool.args);
			yield* emit({
				type: "item.started",
				threadId: context.threadId,
				turnId: active.turnId,
				itemId: RuntimeItemId.make(toolCallId),
				providerRefs: { providerItemId: ProviderItemId.make(toolCallId) },
				payload: {
					itemType: tool.itemType,
					status: "inProgress",
					title: tool.title,
					data: toolData(tool),
					...(detail ? { detail } : {}),
				},
			});
			yield* startSubagentTasks(context, active, toolCallId, tool);
		});

	const updateTool = (
		context: PiSessionContext,
		active: ActiveTurn,
		toolCallId: string,
		tool: ToolState,
		detail: string | undefined,
	) =>
		Effect.gen(function* () {
			yield* emit({
				type: "item.updated",
				threadId: context.threadId,
				turnId: active.turnId,
				itemId: RuntimeItemId.make(toolCallId),
				payload: {
					itemType: tool.itemType,
					status: "inProgress",
					title: tool.title,
					data: toolData(tool),
					...(detail ? { detail } : {}),
				},
			});
			yield* startSubagentTasks(context, active, toolCallId, tool);
		});

	const completeTool = (
		context: PiSessionContext,
		active: ActiveTurn,
		toolCallId: string,
		tool: ToolState,
		status: "completed" | "failed",
		detail?: string,
		result?: unknown,
	) =>
		Effect.gen(function* () {
			active.tools.delete(toolCallId);
			yield* completeSubagentTasks(context, active, toolCallId, tool, result);
			yield* emit({
				type: "item.completed",
				threadId: context.threadId,
				turnId: active.turnId,
				itemId: RuntimeItemId.make(toolCallId),
				payload: {
					itemType: tool.itemType,
					status,
					title: tool.title,
					data: toolData(tool),
					...(detail ? { detail } : {}),
				},
			});
		});

	const closeOpenBlocks = (context: PiSessionContext, active: ActiveTurn) =>
		Effect.gen(function* () {
			for (const block of active.blocks.values()) {
				if (block.started) yield* completeBlock(context, active, block);
			}
			active.blocks.clear();
		});

	const failOpenTools = (context: PiSessionContext, active: ActiveTurn) =>
		Effect.forEach(
			[...active.tools.entries()],
			([toolCallId, tool]) => completeTool(context, active, toolCallId, tool, "failed"),
			{ discard: true },
		);

	const handleAssistantEvent = (
		context: PiSessionContext,
		active: ActiveTurn,
		update: Record<string, unknown>,
	) =>
		Effect.gen(function* () {
			const type = update.type;
			if (typeof type !== "string") return;
			if (type === "toolcall_start") {
				const toolCallId = nonEmptyString(update.id);
				if (!toolCallId) return;
				const tool = toolFor(active, toolCallId, nonEmptyString(update.toolName) ?? "tool");
				if (!tool.started) yield* startTool(context, active, toolCallId, tool);
				return;
			}
			if (type === "toolcall_end") {
				const call = isRecord(update.toolCall) ? update.toolCall : {};
				const toolCallId = nonEmptyString(call.id);
				if (!toolCallId) return;
				const tool = toolFor(active, toolCallId, nonEmptyString(call.name) ?? "tool");
				if (isRecord(call.arguments)) tool.args = call.arguments;
				if (!tool.started) {
					yield* startTool(context, active, toolCallId, tool);
					return;
				}
				yield* updateTool(
					context,
					active,
					toolCallId,
					tool,
					toolInputSummary(tool.toolName, tool.args),
				);
				return;
			}
			const itemType: BlockItemType | undefined = type.startsWith("text_")
				? "assistant_message"
				: type.startsWith("thinking_")
					? "reasoning"
					: undefined;
			if (!itemType) return;
			const { key, block } = blockFor(active, itemType, update.contentIndex);
			if (type.endsWith("_start")) return;
			if (type.endsWith("_delta")) {
				const delta = typeof update.delta === "string" ? update.delta : "";
				if (delta) yield* appendBlockDelta(context, active, block, delta);
				return;
			}
			if (!type.endsWith("_end")) return;
			const snapshot = typeof update.content === "string" ? update.content : "";
			if (!block.started && snapshot) yield* appendBlockDelta(context, active, block, snapshot);
			active.blocks.delete(key);
			if (block.started) yield* completeBlock(context, active, block);
		});

	const reportTokenUsage = (context: PiSessionContext, active: ActiveTurn, usage: unknown) =>
		Effect.gen(function* () {
			const last = messageUsage(usage);
			if (!last) return;
			const usedTokens = last.input + last.output;
			context.lifetimeTokens += usedTokens;
			const snapshot: ThreadTokenUsageSnapshot = {
				usedTokens,
				...(context.lifetimeTokens > usedTokens
					? { totalProcessedTokens: context.lifetimeTokens }
					: {}),
				...(context.contextWindow ? { maxTokens: context.contextWindow } : {}),
				inputTokens: last.input,
				cachedInputTokens: last.cachedInput,
				outputTokens: last.output,
				lastUsedTokens: usedTokens,
				lastInputTokens: last.input,
				lastCachedInputTokens: last.cachedInput,
				lastOutputTokens: last.output,
				compactsAutomatically: true,
			};
			yield* emit({
				type: "thread.token-usage.updated",
				threadId: context.threadId,
				turnId: active.turnId,
				payload: { usage: snapshot },
			});
		});

	const settleTurn = (
		context: PiSessionContext,
		state: "completed" | "failed" | "cancelled",
		errorMessage?: string,
	) =>
		Effect.gen(function* () {
			const active = context.activeTurn;
			if (!active) return;
			yield* closeOpenBlocks(context, active);
			yield* failOpenTools(context, active);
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
				context.rpc
					.send({
						type: "extension_ui_response",
						id: request.piRequestId,
						cancelled: true,
					})
					.pipe(Effect.ignore),
			{ discard: true },
		).pipe(Effect.tap(() => Effect.sync(() => context.pendingUi.clear())));

	const refreshNativeIdentity = Effect.fn("PiAdapter.refreshNativeIdentity")(function* (
		context: PiSessionContext,
	) {
		const response = yield* context.rpc.request({ type: "get_state" });
		const data = isRecord(response.data) ? response.data : {};
		const sessionId = nonEmptyString(data.sessionId);
		if (!sessionId) {
			return yield* new ProviderAdapterRequestError({
				provider: PROVIDER,
				method: "get_state",
				detail: "Pi did not return a native session id.",
			});
		}
		const sessionFile = nonEmptyString(data.sessionFile);
		context.contextWindow = modelContextWindow(data.model) ?? context.contextWindow;
		context.session = {
			...context.session,
			resumeCursor: {
				schemaVersion: 1,
				sessionId,
				...(sessionFile ? { sessionFile } : {}),
			} satisfies PiResumeCursor,
			updatedAt: DateTime.formatIso(yield* DateTime.now),
		};
		return data.isStreaming === true;
	});

	const emitDialog = (context: PiSessionContext, message: PiRpcMessage) =>
		Effect.gen(function* () {
			const piRequestId = nonEmptyString(message.id);
			const method = message.method;
			if (
				!piRequestId ||
				(method !== "select" && method !== "confirm" && method !== "input" && method !== "editor")
			)
				return;
			const requestId = ApprovalRequestId.make(`pi:${piRequestId}`);
			context.pendingUi.set(requestId, { piRequestId, method });
			const title = nonEmptyString(message.title) ?? "Pi question";
			const question =
				method === "confirm"
					? (nonEmptyString(message.message) ?? title)
					: method === "input"
						? (nonEmptyString(message.placeholder) ?? title)
						: method === "editor"
							? (nonEmptyString(message.prefill) ?? title)
							: title;
			const choices =
				method === "select" && Array.isArray(message.options)
					? message.options.flatMap((option) =>
							typeof option === "string" ? [{ label: option, description: "", value: option }] : [],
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

			if (message.type === "agent_start") {
				active.agentStarted = true;
				return;
			}

			if (message.type === "message_start" && isRecord(message.message)) {
				if (message.message.role === "assistant") active.assistantMessageOrdinal += 1;
				return;
			}

			if (message.type === "message_update" && isRecord(message.assistantMessageEvent)) {
				yield* handleAssistantEvent(context, active, message.assistantMessageEvent);
				return;
			}

			if (message.type === "tool_execution_start") {
				const toolCallId = nonEmptyString(message.toolCallId);
				if (!toolCallId) return;
				const tool = toolFor(active, toolCallId, nonEmptyString(message.toolName) ?? "tool");
				if (isRecord(message.args)) tool.args = message.args;
				if (tool.started) {
					yield* updateTool(
						context,
						active,
						toolCallId,
						tool,
						toolInputSummary(tool.toolName, tool.args),
					);
					return;
				}
				yield* startTool(context, active, toolCallId, tool);
				return;
			}

			if (message.type === "tool_execution_update") {
				const toolCallId = nonEmptyString(message.toolCallId);
				if (!toolCallId) return;
				const tool = active.tools.get(toolCallId);
				if (!tool?.started) return;
				yield* progressSubagentTasks(context, active, toolCallId, tool, message.partialResult);
				const text = truncate(textFromToolResult(message.partialResult), MAX_TOOL_OUTPUT_CHARS);
				if (!text || text === tool.lastOutput) return;
				tool.lastOutput = text;
				yield* updateTool(context, active, toolCallId, tool, text);
				return;
			}

			if (message.type === "tool_execution_end") {
				const toolCallId = nonEmptyString(message.toolCallId);
				if (!toolCallId) return;
				const tool = toolFor(active, toolCallId, nonEmptyString(message.toolName) ?? "tool");
				if (!tool.started) yield* startTool(context, active, toolCallId, tool);
				yield* completeTool(
					context,
					active,
					toolCallId,
					tool,
					message.isError === true ? "failed" : "completed",
					truncate(textFromToolResult(message.result), MAX_TOOL_OUTPUT_CHARS),
					message.result ?? {},
				);
				return;
			}

			if (
				message.type === "message_end" &&
				isRecord(message.message) &&
				message.message.role === "assistant"
			) {
				active.stopReason = nonEmptyString(message.message.stopReason);
				active.errorMessage = nonEmptyString(message.message.errorMessage);
				yield* reportTokenUsage(context, active, message.message.usage);
				return;
			}

			if (message.type === "agent_settled") {
				if (!active.agentStarted) return;
				const failed = active.stopReason === "error";
				const cancelled = active.stopReason === "aborted";
				yield* refreshNativeIdentity(context);
				yield* settleTurn(
					context,
					failed ? "failed" : cancelled ? "cancelled" : "completed",
					failed ? (active.errorMessage ?? "Pi ended the turn with an error.") : undefined,
				);
			}
		});

	const handleProcessEvent = (
		context: PiSessionContext,
		event: import("../pi/PiRpc.ts").PiRpcProcessEvent,
	) =>
		Effect.gen(function* () {
			if (event.type === "message") return yield* handleMessage(context, event.message);
			if (event.type === "interactive_response") {
				yield* Effect.gen(function* () {
					const active = context.activeTurn;
					if (
						event.message.command === "prompt" &&
						event.message.success === true &&
						active &&
						!active.agentStarted
					) {
						const isStreaming = yield* refreshNativeIdentity(context);
						if (!isStreaming) yield* settleTurn(context, "completed");
					}
				}).pipe(Effect.ensuring(event.complete));
				return;
			}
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
			const stateResponse = yield* rpc
				.request({ type: "get_state" })
				.pipe(Effect.tapError(() => Scope.close(sessionScope, Exit.void)));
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
				model:
					input.modelSelection?.model ??
					(isRecord(data.model) &&
					nonEmptyString(data.model.provider) &&
					nonEmptyString(data.model.id)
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
				contextWindow: modelContextWindow(data.model),
				lifetimeTokens: 0,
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
				const response = yield* context.rpc.request({ type: "set_model", ...model });
				context.contextWindow = modelContextWindow(response.data) ?? context.contextWindow;
				context.session = { ...context.session, model: selectedModel };
			}
			const thinking = getModelSelectionStringOptionValue(input.modelSelection, "reasoningEffort");
			if (thinking) yield* context.rpc.request({ type: "set_thinking_level", level: thinking });
			const id = yield* crypto.randomUUIDv4.pipe(Effect.orDie);
			const turnId = TurnId.make(id);
			context.activeTurn = {
				turnId,
				blocks: new Map(),
				tools: new Map(),
				assistantMessageOrdinal: 0,
				agentStarted: false,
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
			yield* context.rpc
				.requestInteractive({ type: "prompt", message: input.input })
				.pipe(Effect.tapError((cause) => settleTurn(context, "failed", cause.message)));
			return {
				threadId: input.threadId,
				turnId,
				...(context.session.resumeCursor !== undefined
					? { resumeCursor: context.session.resumeCursor }
					: {}),
			};
		});

	const interruptTurn: ProviderAdapterShape<ProviderAdapterError>["interruptTurn"] = (
		threadId,
		turnId,
	) =>
		Effect.gen(function* () {
			const context = yield* requireSession(threadId);
			const active = context.activeTurn;
			if (!active || (turnId && turnId !== active.turnId)) return;
			yield* context.rpc.request({ type: "clear_queue" }).pipe(Effect.ignore);
			yield* cancelPendingUi(context);
			yield* context.rpc.request({ type: "abort" }).pipe(Effect.ignore);
			yield* refreshNativeIdentity(context).pipe(Effect.ignore);
			yield* closeOpenBlocks(context, active);
			yield* failOpenTools(context, active);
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
			yield* settleTurn(context, "cancelled");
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
