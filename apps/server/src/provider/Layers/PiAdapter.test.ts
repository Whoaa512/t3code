// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
	ApprovalRequestId,
	PiSettings,
	ProviderInstanceId,
	ThreadId,
	ProviderRuntimeEvent,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { writeFakeCli } from "../../testUtils/fakeCli.ts";
import { makePiAdapter } from "./PiAdapter.ts";

const decodePiSettings = Schema.decodeSync(PiSettings);
const instanceId = ProviderInstanceId.make("pi-test");

const fakePiSource = String.raw`
import { appendFileSync } from "node:fs";
const log = process.env.PI_TEST_LOG;
appendFileSync(log, JSON.stringify({ type: "launch", args: process.argv.slice(2), cwd: process.cwd(), home: process.env.HOME, surface: process.env.SUPACODE_SURFACE_ID }) + "\n");
let buffer = "";
let dialog = 0;
let sessionId = "native-session";
let sessionFile = "/tmp/native-session.jsonl";
let isStreaming = false;
const dialogs = [
  { type: "extension_ui_request", id: "select-1", method: "select", title: "Pick", options: ["A", "B"] },
  { type: "extension_ui_request", id: "confirm-1", method: "confirm", title: "Confirm", message: "Continue?" },
  { type: "extension_ui_request", id: "input-1", method: "input", title: "Input", placeholder: "Value" },
  { type: "extension_ui_request", id: "editor-1", method: "editor", title: "Editor", prefill: "draft" },
];
const emit = (value) => process.stdout.write(JSON.stringify(value) + "\n");
const respond = (command, data) => emit({ type: "response", command: command.type, success: true, id: command.id, ...(data ? { data } : {}) });
const finish = (stopReason = "stop", errorMessage) => {
  emit({ type: "message_end", message: { role: "assistant", stopReason, errorMessage } });
  emit({ type: "agent_end", messages: [] });
  emit({ type: "agent_settled" });
  isStreaming = false;
};
const handle = (command) => {
  appendFileSync(log, JSON.stringify(command) + "\n");
  if (command.type === "get_state") return respond(command, { sessionId, sessionFile, isStreaming, model: { provider: "anthropic", id: "claude-sonnet", contextWindow: 200000 } });
  if (command.type === "prompt") {
    if (command.message === "preflight-error") {
      return emit({ type: "response", command: command.type, success: false, id: command.id, error: "Preflight rejected: missing API key." });
    }
    if (command.message === "handled") {
      sessionId = "replacement-session";
      sessionFile = "/tmp/replacement-session.jsonl";
      return respond(command);
    }
    if (command.message === "events-before-ack") {
      emit({ type: "agent_start" });
      finish();
      return respond(command);
    }
    if (["native-error", "empty-error", "missing-error"].includes(command.message)) {
      emit({ type: "agent_start" });
      const errorMessage = command.message === "native-error" ? "Rate limit exceeded. Retry in 30 seconds." : command.message === "empty-error" ? "   " : undefined;
      finish("error", errorMessage);
      return respond(command);
    }
    if (command.message === "blocks") {
      emit({ type: "agent_start" });
      respond(command);
      emit({ type: "message_start", message: { role: "assistant" } });
      emit({ type: "message_update", assistantMessageEvent: { type: "thinking_start", contentIndex: 0 } });
      emit({ type: "message_update", assistantMessageEvent: { type: "thinking_delta", contentIndex: 0, delta: "hmm" } });
      emit({ type: "message_update", assistantMessageEvent: { type: "thinking_end", contentIndex: 0, content: "hmm" } });
      emit({ type: "message_update", assistantMessageEvent: { type: "text_start", contentIndex: 1 } });
      emit({ type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 1, delta: "first" } });
      emit({ type: "message_update", assistantMessageEvent: { type: "text_end", contentIndex: 1, content: "first" } });
      emit({ type: "message_end", message: { role: "assistant", stopReason: "toolUse" } });
      emit({ type: "tool_execution_start", toolCallId: "tool-1", toolName: "bash", args: { command: "pwd" } });
      emit({ type: "tool_execution_end", toolCallId: "tool-1", toolName: "bash", result: { content: [{ type: "text", text: "done" }] }, isError: false });
      emit({ type: "message_start", message: { role: "toolResult" } });
      emit({ type: "message_end", message: { role: "toolResult" } });
      emit({ type: "message_start", message: { role: "assistant" } });
      emit({ type: "message_update", assistantMessageEvent: { type: "text_start", contentIndex: 1 } });
      emit({ type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 1, delta: "second" } });
      emit({ type: "message_update", assistantMessageEvent: { type: "text_end", contentIndex: 1, content: "second" } });
      emit({ type: "message_update", assistantMessageEvent: { type: "text_start", contentIndex: 2 } });
      emit({ type: "message_update", assistantMessageEvent: { type: "text_end", contentIndex: 2, content: "snapshot-only" } });
      return finish();
    }
    if (command.message === "tool-parity") {
      emit({ type: "agent_start" });
      respond(command);
      emit({ type: "tool_execution_start", toolCallId: "bash-1", toolName: "bash", args: { command: "ls -la" } });
      emit({ type: "tool_execution_update", toolCallId: "bash-1", toolName: "bash", partialResult: { content: [{ type: "text", text: "total 48" }] } });
      emit({ type: "tool_execution_update", toolCallId: "bash-1", toolName: "bash", partialResult: { content: [{ type: "text", text: "total 48" }] } });
      emit({ type: "tool_execution_end", toolCallId: "bash-1", toolName: "bash", result: { content: [{ type: "text", text: "total 48\nfoo" }] }, isError: false });
      emit({ type: "tool_execution_start", toolCallId: "edit-1", toolName: "edit", args: { path: "src/a.ts", oldText: "a", newText: "b" } });
      emit({ type: "tool_execution_end", toolCallId: "edit-1", toolName: "edit", result: { content: [{ type: "text", text: "ok" }] }, isError: false });
      return finish();
    }
    if (command.message === "tool-compose") {
      emit({ type: "agent_start" });
      respond(command);
      emit({ type: "message_start", message: { role: "assistant" } });
      emit({ type: "message_update", assistantMessageEvent: { type: "toolcall_start", contentIndex: 0, id: "bash-1", toolName: "bash" } });
      emit({ type: "message_update", assistantMessageEvent: { type: "toolcall_delta", contentIndex: 0, id: "bash-1", delta: '{"command":' } });
      emit({ type: "message_update", assistantMessageEvent: { type: "toolcall_end", contentIndex: 0, toolCall: { type: "toolCall", id: "bash-1", name: "bash", arguments: { command: "ls -la" } } } });
      emit({ type: "message_end", message: { role: "assistant", stopReason: "toolUse" } });
      emit({ type: "tool_execution_start", toolCallId: "bash-1", toolName: "bash", args: { command: "ls -la" } });
      emit({ type: "tool_execution_update", toolCallId: "bash-1", toolName: "bash", partialResult: { content: [{ type: "text", text: "total 48" }] } });
      emit({ type: "tool_execution_end", toolCallId: "bash-1", toolName: "bash", result: { content: [{ type: "text", text: "total 48" }] }, isError: false });
      return finish();
    }
    if (command.message === "usage") {
      emit({ type: "agent_start" });
      respond(command);
      emit({ type: "message_start", message: { role: "assistant" } });
      emit({ type: "message_end", message: { role: "assistant", stopReason: "toolUse", usage: { input: 100, output: 20, cacheRead: 300, cacheWrite: 50, totalTokens: 470 } } });
      emit({ type: "message_start", message: { role: "assistant" } });
      emit({ type: "message_end", message: { role: "assistant", stopReason: "toolUse", usage: { input: 100, output: 20, cacheRead: 300, cacheWrite: 50, totalTokens: 470 } } });
      emit({ type: "message_start", message: { role: "assistant" } });
      emit({ type: "message_end", message: { role: "assistant", stopReason: "toolUse", usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0 } } });
      emit({ type: "message_start", message: { role: "assistant" } });
      emit({ type: "message_end", message: { role: "assistant", stopReason: "toolUse" } });
      emit({ type: "message_start", message: { role: "assistant" } });
      emit({ type: "message_end", message: { role: "assistant", stopReason: "stop", usage: { input: 10, output: 40, cacheRead: 500, cacheWrite: 0, totalTokens: 550 } } });
      emit({ type: "agent_end", messages: [] });
      return emit({ type: "agent_settled" });
    }
    if (command.message === "subagent") {
      emit({ type: "agent_start" });
      respond(command);
      const args = { tasks: [{ agent: "scout", task: "Map the repo" }, { agent: "critic", task: "Review it" }] };
      const running = (agent, task, text) => ({ agent, agentSource: "user", task, exitCode: -1, messages: text ? [{ role: "assistant", content: [{ type: "text", text }] }] : [], stderr: "", usage: { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, cost: 0, contextTokens: 0, turns: 2 } });
      emit({ type: "message_start", message: { role: "assistant" } });
      emit({ type: "message_update", assistantMessageEvent: { type: "toolcall_end", contentIndex: 0, toolCall: { type: "toolCall", id: "sub-1", name: "subagent", arguments: args } } });
      emit({ type: "message_end", message: { role: "assistant", stopReason: "toolUse" } });
      emit({ type: "tool_execution_start", toolCallId: "sub-1", toolName: "subagent", args });
      emit({ type: "tool_execution_update", toolCallId: "sub-1", toolName: "subagent", partialResult: { content: [{ type: "text", text: "running" }], details: { mode: "parallel", results: [running("scout", "Map the repo", "found 3 modules"), running("critic", "Review it")] } } });
      emit({ type: "tool_execution_update", toolCallId: "sub-1", toolName: "subagent", partialResult: { content: [{ type: "text", text: "running" }], details: { mode: "parallel", results: [running("scout", "Map the repo", "found 3 modules"), running("critic", "Review it")] } } });
      emit({ type: "tool_execution_update", toolCallId: "sub-1", toolName: "subagent", partialResult: { content: [], details: "not-an-object" } });
      emit({ type: "tool_execution_end", toolCallId: "sub-1", toolName: "subagent", result: { content: [{ type: "text", text: "done" }], details: { mode: "parallel", results: [{ ...running("scout", "Map the repo", "final report"), exitCode: 0, stopReason: "stop" }, { ...running("critic", "Review it"), exitCode: 1, stopReason: "error" }] } }, isError: false });
      return finish();
    }
    if (command.message === "subagent-abort") {
      emit({ type: "agent_start" });
      respond(command);
      emit({ type: "tool_execution_start", toolCallId: "sub-1", toolName: "subagent", args: { agent: "scout", task: "Map the repo" } });
      return finish("aborted");
    }
    if (command.message === "tool-abort") {
      emit({ type: "agent_start" });
      respond(command);
      emit({ type: "tool_execution_start", toolCallId: "bash-1", toolName: "bash", args: { command: "sleep 99" } });
      return finish("aborted");
    }
    if (command.message === "hang") {
      emit({ type: "agent_start" });
      respond(command);
      emit({ type: "message_start", message: { role: "assistant" } });
      emit({ type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "working" } });
      emit({ type: "tool_execution_start", toolCallId: "hang-1", toolName: "bash", args: { command: "sleep 99" } });
      return;
    }
    if (command.message === "after-stale") {
      isStreaming = true;
      respond(command);
      emit({ type: "agent_settled" });
      emit({ type: "agent_start" });
      emit({ type: "message_end", message: { role: "assistant", stopReason: "stop" } });
      emit({ type: "agent_end", messages: [] });
      return emit({ type: "agent_settled" });
    }
    if (command.message === "tool-result-after-error") {
      emit({ type: "agent_start" });
      respond(command);
      emit({ type: "message_start", message: { role: "assistant" } });
      emit({ type: "message_end", message: { role: "assistant", stopReason: "error", errorMessage: "boom" } });
      emit({ type: "message_start", message: { role: "toolResult" } });
      emit({ type: "message_end", message: { role: "toolResult" } });
      emit({ type: "agent_end", messages: [] });
      emit({ type: "agent_settled" });
      return;
    }
    respond(command);
    isStreaming = true;
    if (command.message === "error") return process.stdout.write("{not-json}\n");
    emit({ type: "agent_start" });
    emit({ type: "message_update", assistantMessageEvent: { type: "text_delta", delta: "hello 🐕" } });
    emit({ type: "tool_execution_start", toolCallId: "tool-1", toolName: "bash", args: { command: "pwd" } });
    emit({ type: "tool_execution_update", toolCallId: "tool-1", toolName: "bash", partialResult: { content: [{ type: "text", text: "partial" }] } });
    emit({ type: "tool_execution_end", toolCallId: "tool-1", toolName: "bash", result: { content: [{ type: "text", text: "done" }] }, isError: false });
    if (command.message === "cancel") {
      emit({ type: "tool_execution_start", toolCallId: "tool-2", toolName: "bash", args: { command: "sleep 99" } });
      emit({ type: "agent_end", messages: [], willRetry: false });
      return emit({ type: "extension_ui_request", id: "cancel-1", method: "input", title: "Waiting" });
    }
    return emit(dialogs[dialog]);
  }
  if (command.type === "extension_ui_response") {
    if (command.id === "cancel-1") return;
    dialog++;
    if (dialog < dialogs.length) emit(dialogs[dialog]);
    else finish();
    return;
  }
  respond(command);
};
process.stdin.on("data", (chunk) => {
  buffer += chunk.toString("utf8");
  for (;;) {
    const newline = buffer.indexOf("\n");
    if (newline < 0) break;
    const line = buffer.slice(0, newline);
    buffer = buffer.slice(newline + 1);
    if (line) handle(JSON.parse(line));
  }
});
`;

const testLayer = NodeServices.layer;

const runTurn = (input: string) =>
	Effect.gen(function* () {
		const root = yield* Effect.promise(() =>
			NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), `t3-pi-${input}-`)),
		);
		const binaryPath = writeFakeCli({
			directory: root,
			name: "pi",
			source: fakePiSource,
			env: { PI_TEST_LOG: NodePath.join(root, "rpc.jsonl") },
		});
		const adapter = yield* makePiAdapter(decodePiSettings({ binaryPath }), {
			instanceId,
			environment: { ...process.env },
			defaultCwd: root,
			compatibilityExtensionPath: "/tmp/compat.mjs",
		});
		const threadId = ThreadId.make(`pi-${input}-thread`);
		yield* adapter.startSession({
			threadId,
			providerInstanceId: instanceId,
			runtimeMode: "full-access",
		});
		const seen: ProviderRuntimeEvent[] = [];
		const completed = yield* Deferred.make<void>();
		const fiber = yield* Effect.forkChild(
			Stream.runForEach(adapter.streamEvents, (event) => {
				seen.push(event);
				return event.type === "turn.completed"
					? Deferred.succeed(completed, undefined).pipe(Effect.asVoid)
					: Effect.void;
			}),
		);
		yield* adapter.sendTurn({ threadId, input });
		yield* Deferred.await(completed);
		yield* Fiber.interrupt(fiber);
		return { adapter, threadId, seen };
	});

it.layer(testLayer)("PiAdapter fake RPC", (it) => {
	it.effect("streams tools through settlement and round-trips semantic dialogs", () =>
		Effect.gen(function* () {
			const root = yield* Effect.promise(() =>
				NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-pi-")),
			);
			const log = NodePath.join(root, "rpc.jsonl");
			const binaryPath = writeFakeCli({
				directory: root,
				name: "pi",
				source: fakePiSource,
				env: { PI_TEST_LOG: log },
			});
			const adapter = yield* makePiAdapter(decodePiSettings({ binaryPath }), {
				instanceId,
				environment: {
					...process.env,
					HOME: NodePath.join(root, "home"),
					SUPACODE_SURFACE_ID: "must-not-leak",
				},
				defaultCwd: root,
				compatibilityExtensionPath: "/tmp/t3-pi-extension.mjs",
			});
			const threadId = ThreadId.make("pi-thread");
			const session = yield* adapter.startSession({
				threadId,
				providerInstanceId: instanceId,
				runtimeMode: "full-access",
				modelSelection: { instanceId, model: "anthropic/claude-sonnet" },
			});
			expect(session.resumeCursor).toEqual({
				schemaVersion: 1,
				sessionId: "native-session",
				sessionFile: "/tmp/native-session.jsonl",
			});

			const seen: ProviderRuntimeEvent[] = [];
			const completed = yield* Deferred.make<void>();
			const eventFiber = yield* Effect.forkChild(
				Stream.runForEach(adapter.streamEvents, (event) =>
					Effect.gen(function* () {
						seen.push(event);
						if (event.type === "user-input.requested" && event.requestId) {
							const header = event.payload.questions[0]?.header;
							const answers =
								header === "Pick"
									? { value: "B" }
									: header === "Confirm"
										? { confirmed: "true" }
										: header === "Input"
											? { value: "typed" }
											: { value: "edited\ntext" };
							yield* adapter.respondToUserInput(
								threadId,
								ApprovalRequestId.make(event.requestId),
								answers,
							);
						}
						if (event.type === "turn.completed") yield* Deferred.succeed(completed, undefined);
					}),
				),
			);

			yield* adapter.sendTurn({ threadId, input: "dogfood" });
			yield* Deferred.await(completed);
			yield* Fiber.interrupt(eventFiber);

			expect(
				seen.some((event) => event.type === "content.delta" && event.payload.delta === "hello 🐕"),
			).toBe(true);
			expect(
				seen.some((event) => event.type === "item.completed" && event.itemId === "tool-1"),
			).toBe(true);
			expect(seen.filter((event) => event.type === "user-input.requested")).toHaveLength(4);
			expect(seen.at(-1)).toMatchObject({
				type: "turn.completed",
				payload: { state: "completed" },
			});

			yield* adapter.stopSession(threadId);
			const realRoot = yield* Effect.promise(() => NodeFSP.realpath(root));
			const lines = (yield* Effect.promise(() => NodeFSP.readFile(log, "utf8")))
				.trim()
				.split("\n")
				.map((line) => JSON.parse(line));
			expect(lines[0]).toMatchObject({
				type: "launch",
				cwd: realRoot,
				home: NodePath.join(root, "home"),
			});
			expect(lines[0].surface).toBeUndefined();
			expect(lines[0].args).toEqual([
				"--mode",
				"rpc",
				"-e",
				"/tmp/t3-pi-extension.mjs",
				"--model",
				"anthropic/claude-sonnet",
			]);
			expect(lines.filter((line) => line.type === "extension_ui_response")).toEqual([
				{ type: "extension_ui_response", id: "select-1", value: "B" },
				{ type: "extension_ui_response", id: "confirm-1", confirmed: true },
				{ type: "extension_ui_response", id: "input-1", value: "typed" },
				{ type: "extension_ui_response", id: "editor-1", value: "edited\ntext" },
			]);
		}).pipe(Effect.scoped),
	);

	it.effect("resumes the native session and clears queues, dialogs, and work on cancel", () =>
		Effect.gen(function* () {
			const root = yield* Effect.promise(() =>
				NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-pi-resume-")),
			);
			const log = NodePath.join(root, "rpc.jsonl");
			const binaryPath = writeFakeCli({
				directory: root,
				name: "pi",
				source: fakePiSource,
				env: { PI_TEST_LOG: log },
			});
			const adapter = yield* makePiAdapter(
				decodePiSettings({
					binaryPath,
					launchArgs: "-e /tmp/user-extension.mjs --name dogfood",
				}),
				{
					instanceId,
					environment: { ...process.env },
					defaultCwd: root,
					compatibilityExtensionPath: "/tmp/compat.mjs",
				},
			);
			const threadId = ThreadId.make("pi-resume-thread");
			yield* adapter.startSession({
				threadId,
				providerInstanceId: instanceId,
				runtimeMode: "full-access",
				resumeCursor: {
					schemaVersion: 1,
					sessionId: "native-session",
					sessionFile: "/tmp/native-session.jsonl",
				},
			});
			const requested = yield* Deferred.make<void>();
			const seen: ProviderRuntimeEvent[] = [];
			const fiber = yield* Effect.forkChild(
				Stream.runForEach(adapter.streamEvents, (event) => {
					seen.push(event);
					return event.type === "user-input.requested"
						? Deferred.succeed(requested, undefined).pipe(Effect.asVoid)
						: Effect.void;
				}),
			);
			const turn = yield* adapter.sendTurn({ threadId, input: "cancel" });
			yield* Deferred.await(requested);
			expect((yield* adapter.listSessions())[0]?.activeTurnId).toBe(turn.turnId);
			yield* adapter.interruptTurn(threadId, turn.turnId);
			yield* adapter.stopSession(threadId);
			yield* Fiber.interrupt(fiber);

			const textItem = seen.find((event) => event.type === "content.delta")?.itemId;
			expect(textItem).toBeDefined();
			expect(
				seen.filter((event) => event.type === "item.completed").map((event) => event.itemId),
			).toEqual(["tool-1", textItem, "tool-2"]);
			expect(
				seen.find((event) => event.itemId === "tool-2" && event.type === "item.completed"),
			).toMatchObject({
				payload: { status: "failed" },
			});
			expect(seen.filter((event) => event.type === "turn.aborted")).toHaveLength(1);
			expect(seen.filter((event) => event.type === "turn.completed")).toHaveLength(0);
			expect(seen.at(-1)).toMatchObject({ type: "session.exited" });

			const lines = (yield* Effect.promise(() => NodeFSP.readFile(log, "utf8")))
				.trim()
				.split("\n")
				.map((line) => JSON.parse(line));
			expect(lines[0].args).toEqual([
				"--mode",
				"rpc",
				"-e",
				"/tmp/compat.mjs",
				"-e",
				"/tmp/user-extension.mjs",
				"--name",
				"dogfood",
				"--session",
				"/tmp/native-session.jsonl",
			]);
			const cancellation = lines.filter((line) =>
				["clear_queue", "extension_ui_response", "abort"].includes(line.type),
			);
			expect(cancellation.map((line) => line.type)).toEqual([
				"clear_queue",
				"extension_ui_response",
				"abort",
			]);
			expect(cancellation[1]).toMatchObject({ id: "cancel-1", cancelled: true });
		}).pipe(Effect.scoped),
	);

	for (const [input, errorMessage] of [
		["native-error", "Rate limit exceeded. Retry in 30 seconds."],
		["empty-error", "Pi ended the turn with an error."],
		["missing-error", "Pi ended the turn with an error."],
	] as const) {
		it.effect(`reports failed turn details for ${input}`, () =>
			Effect.gen(function* () {
				const root = yield* Effect.promise(() =>
					NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-pi-native-error-")),
				);
				const binaryPath = writeFakeCli({
					directory: root,
					name: "pi",
					source: fakePiSource,
					env: { PI_TEST_LOG: NodePath.join(root, "rpc.jsonl") },
				});
				const adapter = yield* makePiAdapter(decodePiSettings({ binaryPath }), {
					instanceId,
					environment: { ...process.env },
					defaultCwd: root,
					compatibilityExtensionPath: "/tmp/compat.mjs",
				});
				const threadId = ThreadId.make("pi-native-error-thread");
				yield* adapter.startSession({
					threadId,
					providerInstanceId: instanceId,
					runtimeMode: "full-access",
				});
				const completed = yield* Deferred.make<ProviderRuntimeEvent>();
				const fiber = yield* Effect.forkChild(
					Stream.runForEach(adapter.streamEvents, (event) =>
						event.type === "turn.completed"
							? Deferred.succeed(completed, event).pipe(Effect.asVoid)
							: Effect.void,
					),
				);
				yield* adapter.sendTurn({ threadId, input });
				expect(yield* Deferred.await(completed)).toMatchObject({
					type: "turn.completed",
					payload: { state: "failed", stopReason: "error", errorMessage },
				});
				expect((yield* adapter.listSessions())[0]).toMatchObject({
					status: "error",
					lastError: errorMessage,
				});
				yield* Fiber.interrupt(fiber);
			}).pipe(Effect.scoped),
		);
	}

	it.effect("terminates the turn and session on malformed provider output", () =>
		Effect.gen(function* () {
			const root = yield* Effect.promise(() =>
				NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-pi-error-")),
			);
			const log = NodePath.join(root, "rpc.jsonl");
			const binaryPath = writeFakeCli({
				directory: root,
				name: "pi",
				source: fakePiSource,
				env: { PI_TEST_LOG: log },
			});
			const adapter = yield* makePiAdapter(decodePiSettings({ binaryPath }), {
				instanceId,
				environment: { ...process.env },
				defaultCwd: root,
				compatibilityExtensionPath: "/tmp/compat.mjs",
			});
			const threadId = ThreadId.make("pi-error-thread");
			yield* adapter.startSession({
				threadId,
				providerInstanceId: instanceId,
				runtimeMode: "full-access",
			});
			const exited = yield* Deferred.make<void>();
			const seen: ProviderRuntimeEvent[] = [];
			const fiber = yield* Effect.forkChild(
				Stream.runForEach(adapter.streamEvents, (event) => {
					seen.push(event);
					return event.type === "session.exited"
						? Deferred.succeed(exited, undefined).pipe(Effect.asVoid)
						: Effect.void;
				}),
			);
			yield* adapter.sendTurn({ threadId, input: "error" });
			yield* Deferred.await(exited);
			yield* Fiber.interrupt(fiber);

			expect(seen.some((event) => event.type === "runtime.error")).toBe(true);
			expect(
				seen.some((event) => event.type === "turn.completed" && event.payload.state === "failed"),
			).toBe(true);
			expect(yield* adapter.hasSession(threadId)).toBe(false);
		}).pipe(Effect.scoped),
	);

	it.effect("fails exactly once when preflight rejects before agent_start", () =>
		Effect.gen(function* () {
			const root = yield* Effect.promise(() =>
				NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-pi-preflight-")),
			);
			const binaryPath = writeFakeCli({
				directory: root,
				name: "pi",
				source: fakePiSource,
				env: { PI_TEST_LOG: NodePath.join(root, "rpc.jsonl") },
			});
			const adapter = yield* makePiAdapter(decodePiSettings({ binaryPath }), {
				instanceId,
				environment: { ...process.env },
				defaultCwd: root,
				compatibilityExtensionPath: "/tmp/compat.mjs",
			});
			const threadId = ThreadId.make("pi-preflight-thread");
			yield* adapter.startSession({
				threadId,
				providerInstanceId: instanceId,
				runtimeMode: "full-access",
			});
			const seen: ProviderRuntimeEvent[] = [];
			const completed = yield* Deferred.make<void>();
			const fiber = yield* Effect.forkChild(
				Stream.runForEach(adapter.streamEvents, (event) => {
					seen.push(event);
					return event.type === "turn.completed"
						? Deferred.succeed(completed, undefined).pipe(Effect.asVoid)
						: Effect.void;
				}),
			);

			const error = yield* adapter
				.sendTurn({ threadId, input: "preflight-error" })
				.pipe(Effect.flip);
			yield* Deferred.await(completed);
			yield* Fiber.interrupt(fiber);

			expect(error.message).toContain("Preflight rejected: missing API key.");
			const completions = seen.filter((event) => event.type === "turn.completed");
			expect(completions).toHaveLength(1);
			expect(completions[0]).toMatchObject({
				payload: { state: "failed", errorMessage: error.message },
			});
			expect((yield* adapter.listSessions())[0]).toMatchObject({
				status: "error",
				lastError: error.message,
			});
		}).pipe(Effect.scoped),
	);

	it.effect("completes handled prompts and persists replacement native identity", () =>
		Effect.gen(function* () {
			const root = yield* Effect.promise(() =>
				NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-pi-handled-")),
			);
			const binaryPath = writeFakeCli({
				directory: root,
				name: "pi",
				source: fakePiSource,
				env: { PI_TEST_LOG: NodePath.join(root, "rpc.jsonl") },
			});
			const adapter = yield* makePiAdapter(decodePiSettings({ binaryPath }), {
				instanceId,
				environment: { ...process.env },
				defaultCwd: root,
				compatibilityExtensionPath: "/tmp/compat.mjs",
			});
			const threadId = ThreadId.make("pi-handled-thread");
			yield* adapter.startSession({
				threadId,
				providerInstanceId: instanceId,
				runtimeMode: "full-access",
			});

			const result = yield* adapter.sendTurn({ threadId, input: "handled" });

			expect(result.resumeCursor).toEqual({
				schemaVersion: 1,
				sessionId: "replacement-session",
				sessionFile: "/tmp/replacement-session.jsonl",
			});
			expect((yield* adapter.listSessions())[0]).toMatchObject({
				status: "ready",
				resumeCursor: result.resumeCursor,
			});
		}).pipe(Effect.scoped),
	);

	it.effect("streams assistant text and reasoning as per-block items", () =>
		Effect.gen(function* () {
			const root = yield* Effect.promise(() =>
				NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-pi-blocks-")),
			);
			const binaryPath = writeFakeCli({
				directory: root,
				name: "pi",
				source: fakePiSource,
				env: { PI_TEST_LOG: NodePath.join(root, "rpc.jsonl") },
			});
			const adapter = yield* makePiAdapter(decodePiSettings({ binaryPath }), {
				instanceId,
				environment: { ...process.env },
				defaultCwd: root,
				compatibilityExtensionPath: "/tmp/compat.mjs",
			});
			const threadId = ThreadId.make("pi-blocks-thread");
			yield* adapter.startSession({
				threadId,
				providerInstanceId: instanceId,
				runtimeMode: "full-access",
			});
			const seen: ProviderRuntimeEvent[] = [];
			const completed = yield* Deferred.make<void>();
			const fiber = yield* Effect.forkChild(
				Stream.runForEach(adapter.streamEvents, (event) => {
					seen.push(event);
					return event.type === "turn.completed"
						? Deferred.succeed(completed, undefined).pipe(Effect.asVoid)
						: Effect.void;
				}),
			);
			yield* adapter.sendTurn({ threadId, input: "blocks" });
			yield* Deferred.await(completed);
			yield* Fiber.interrupt(fiber);

			const deltaItem = (delta: string) =>
				seen.find((event) => event.type === "content.delta" && event.payload.delta === delta)
					?.itemId;
			const indexOf = (predicate: (event: ProviderRuntimeEvent) => boolean) =>
				seen.findIndex(predicate);
			const first = deltaItem("first");
			const second = deltaItem("second");
			const snapshot = deltaItem("snapshot-only");
			const reasoning = deltaItem("hmm");
			expect(first).toBeDefined();
			expect(second).toBeDefined();
			expect(snapshot).toBeDefined();
			expect(new Set([first, second, snapshot, reasoning]).size).toBe(4);

			const completedIndex = (itemId: unknown) =>
				indexOf((event) => event.type === "item.completed" && event.itemId === itemId);
			const reasoningCompleted = completedIndex(reasoning);
			const firstStarted = indexOf(
				(event) => event.type === "item.started" && event.itemId === first,
			);
			const firstCompleted = completedIndex(first);
			const toolStarted = indexOf(
				(event) => event.type === "item.started" && event.itemId === "tool-1",
			);
			const secondCompleted = completedIndex(second);
			const snapshotStarted = indexOf(
				(event) => event.type === "item.started" && event.itemId === snapshot,
			);
			const snapshotCompleted = completedIndex(snapshot);
			const turnCompleted = indexOf((event) => event.type === "turn.completed");
			expect(reasoningCompleted).toBeGreaterThan(-1);
			expect(reasoningCompleted).toBeLessThan(firstStarted);
			expect(firstCompleted).toBeLessThan(toolStarted);
			expect(toolStarted).toBeLessThan(secondCompleted);
			expect(secondCompleted).toBeLessThan(snapshotStarted);
			expect(snapshotStarted).toBeLessThan(snapshotCompleted);
			expect(snapshotCompleted).toBeLessThan(turnCompleted);
			expect(seen.filter((event) => event.type === "item.completed")).toHaveLength(5);
			expect(seen[turnCompleted]).toMatchObject({ payload: { state: "completed" } });
		}).pipe(Effect.scoped),
	);

	it.effect("presents tools with Claude-parity titles, data, and deduplicated output", () =>
		Effect.gen(function* () {
			const { adapter, threadId, seen } = yield* runTurn("tool-parity");
			const forItem = (itemId: string) => seen.filter((event) => event.itemId === itemId);

			const bash = forItem("bash-1");
			expect(bash.map((event) => event.type)).toEqual([
				"item.started",
				"item.updated",
				"item.completed",
			]);
			const bashData = { toolName: "bash", item: { input: { command: "ls -la" } } };
			expect(bash[0]).toMatchObject({
				payload: {
					itemType: "command_execution",
					title: "Command run",
					detail: "ls -la",
					data: bashData,
				},
			});
			expect(bash[1]).toMatchObject({ payload: { detail: "total 48", data: bashData } });
			expect(bash[2]).toMatchObject({
				payload: { status: "completed", detail: "total 48\nfoo", data: bashData },
			});

			const edit = forItem("edit-1");
			expect(edit.map((event) => event.type)).toEqual(["item.started", "item.completed"]);
			expect(edit[0]).toMatchObject({
				payload: {
					itemType: "file_change",
					title: "File change",
					detail: "src/a.ts",
					data: { toolName: "edit", item: { input: { path: "src/a.ts" } } },
				},
			});
			yield* adapter.stopSession(threadId);
		}).pipe(Effect.scoped),
	);

	it.effect("starts the tool row while the model composes the call", () =>
		Effect.gen(function* () {
			const { seen } = yield* runTurn("tool-compose");
			const bash = seen.filter((event) => event.itemId === "bash-1");
			const types = bash.map((event) => event.type);
			expect(types[0]).toBe("item.started");
			expect(types.filter((type) => type === "item.started")).toHaveLength(1);
			expect(types.at(-1)).toBe("item.completed");
			expect(bash[0]).toMatchObject({
				payload: {
					itemType: "command_execution",
					title: "Command run",
					data: { toolName: "bash", item: { input: {} } },
				},
			});
			expect(bash[0]?.payload).not.toHaveProperty("detail");
			expect(bash[1]).toMatchObject({
				type: "item.updated",
				payload: { detail: "ls -la", data: { item: { input: { command: "ls -la" } } } },
			});
			const toolcallEndIndex = seen.indexOf(bash[1]!);
			const messageEndIndex = seen.findIndex(
				(event) => event.type === "item.updated" && event.payload.detail === "total 48",
			);
			expect(toolcallEndIndex).toBeLessThan(messageEndIndex);
			expect(bash.at(-1)).toMatchObject({
				payload: { status: "completed", detail: "total 48" },
			});
		}).pipe(Effect.scoped),
	);

	it.effect("reports context occupancy per assistant message and lifetime totals", () =>
		Effect.gen(function* () {
			const { seen } = yield* runTurn("usage");
			const usage = seen.flatMap((event) =>
				event.type === "thread.token-usage.updated" ? [event.payload.usage] : [],
			);
			expect(usage).toEqual([
				{
					usedTokens: 470,
					maxTokens: 200000,
					inputTokens: 450,
					cachedInputTokens: 300,
					outputTokens: 20,
					lastUsedTokens: 470,
					lastInputTokens: 450,
					lastCachedInputTokens: 300,
					lastOutputTokens: 20,
					compactsAutomatically: true,
				},
				{
					usedTokens: 470,
					totalProcessedTokens: 940,
					maxTokens: 200000,
					inputTokens: 450,
					cachedInputTokens: 300,
					outputTokens: 20,
					lastUsedTokens: 470,
					lastInputTokens: 450,
					lastCachedInputTokens: 300,
					lastOutputTokens: 20,
					compactsAutomatically: true,
				},
				{
					usedTokens: 550,
					totalProcessedTokens: 1490,
					maxTokens: 200000,
					inputTokens: 510,
					cachedInputTokens: 500,
					outputTokens: 40,
					lastUsedTokens: 550,
					lastInputTokens: 510,
					lastCachedInputTokens: 500,
					lastOutputTokens: 40,
					compactsAutomatically: true,
				},
			]);
			expect(seen.at(-1)).toMatchObject({ type: "turn.completed" });
		}).pipe(Effect.scoped),
	);

	it.effect("fails open tool rows when the turn is aborted mid-tool", () =>
		Effect.gen(function* () {
			const { seen } = yield* runTurn("tool-abort");
			const bash = seen.filter((event) => event.itemId === "bash-1");
			expect(bash.map((event) => event.type)).toEqual(["item.started", "item.completed"]);
			expect(bash[1]).toMatchObject({ payload: { status: "failed" } });
			expect(seen.at(-1)).toMatchObject({
				type: "turn.completed",
				payload: { state: "cancelled" },
			});
		}).pipe(Effect.scoped),
	);

	it.effect("surfaces subagent members as tasks with deduplicated progress", () =>
		Effect.gen(function* () {
			const { seen } = yield* runTurn("subagent");
			const decode = Schema.decodeUnknownSync(ProviderRuntimeEvent);
			const tasks = seen.filter((event) => event.type.startsWith("task."));
			for (const event of tasks) decode(event);

			const parent = seen.filter((event) => event.itemId === "sub-1");
			expect(parent[0]).toMatchObject({
				type: "item.started",
				payload: { itemType: "collab_agent_tool_call", title: "Subagent task" },
			});
			expect(parent.at(-1)).toMatchObject({
				type: "item.completed",
				payload: { status: "completed" },
			});

			const started = tasks.filter((event) => event.type === "task.started");
			expect(started).toHaveLength(2);
			expect(started[0]).toMatchObject({
				payload: {
					taskId: "sub-1:0",
					taskType: "subagent",
					toolUseId: "sub-1",
					title: "scout",
					description: "Map the repo",
					agentIndex: 0,
				},
			});
			expect(started[1]).toMatchObject({
				payload: { taskId: "sub-1:1", title: "critic", agentIndex: 1 },
			});
			expect(seen.indexOf(started[0]!)).toBeLessThan(
				seen.findIndex((event) => event.type === "item.updated" && event.itemId === "sub-1"),
			);

			const progress = tasks.filter((event) => event.type === "task.progress");
			expect(progress.map((event) => event.payload)).toMatchObject([
				{ taskId: "sub-1:0", description: "found 3 modules" },
				{ taskId: "sub-1:1", description: "2 turns" },
			]);

			const completed = tasks.filter((event) => event.type === "task.completed");
			expect(completed.map((event) => event.payload)).toMatchObject([
				{ taskId: "sub-1:0", status: "completed", summary: "final report" },
				{ taskId: "sub-1:1", status: "failed" },
			]);
			expect(seen.indexOf(completed[1]!)).toBeLessThan(seen.indexOf(parent.at(-1)!));
		}).pipe(Effect.scoped),
	);

	it.effect("stops open subagent tasks when the turn is aborted", () =>
		Effect.gen(function* () {
			const { seen } = yield* runTurn("subagent-abort");
			const tasks = seen.filter((event) => event.type.startsWith("task."));
			expect(tasks.map((event) => [event.type, event.payload])).toMatchObject([
				["task.started", { taskId: "sub-1:0", title: "scout", agentIndex: 0 }],
				["task.completed", { taskId: "sub-1:0", status: "stopped" }],
			]);
			expect(seen.at(-1)).toMatchObject({
				type: "turn.completed",
				payload: { state: "cancelled" },
			});
		}).pipe(Effect.scoped),
	);

	it.effect("ignores a stale agent_settled from an interrupted turn", () =>
		Effect.gen(function* () {
			const root = yield* Effect.promise(() =>
				NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-pi-stale-")),
			);
			const binaryPath = writeFakeCli({
				directory: root,
				name: "pi",
				source: fakePiSource,
				env: { PI_TEST_LOG: NodePath.join(root, "rpc.jsonl") },
			});
			const adapter = yield* makePiAdapter(decodePiSettings({ binaryPath }), {
				instanceId,
				environment: { ...process.env },
				defaultCwd: root,
				compatibilityExtensionPath: "/tmp/compat.mjs",
			});
			const threadId = ThreadId.make("pi-stale-thread");
			yield* adapter.startSession({
				threadId,
				providerInstanceId: instanceId,
				runtimeMode: "full-access",
			});
			const seen: ProviderRuntimeEvent[] = [];
			const toolStarted = yield* Deferred.make<void>();
			const completed = yield* Deferred.make<void>();
			const fiber = yield* Effect.forkChild(
				Stream.runForEach(adapter.streamEvents, (event) => {
					seen.push(event);
					if (event.type === "item.started" && event.itemId === "hang-1") {
						return Deferred.succeed(toolStarted, undefined).pipe(Effect.asVoid);
					}
					return event.type === "turn.completed"
						? Deferred.succeed(completed, undefined).pipe(Effect.asVoid)
						: Effect.void;
				}),
			);
			const first = yield* adapter.sendTurn({ threadId, input: "hang" });
			yield* Deferred.await(toolStarted);
			yield* adapter.interruptTurn(threadId, first.turnId);
			const second = yield* adapter.sendTurn({ threadId, input: "after-stale" });
			yield* Deferred.await(completed);
			yield* Fiber.interrupt(fiber);

			const completions = seen.filter((event) => event.type === "turn.completed");
			expect(completions).toHaveLength(1);
			expect(completions[0]).toMatchObject({
				turnId: second.turnId,
				payload: { state: "completed", stopReason: "stop" },
			});
			expect((yield* adapter.listSessions())[0]?.status).toBe("ready");
		}).pipe(Effect.scoped),
	);

	it.effect("settles the active turn and fails open work when the session stops", () =>
		Effect.gen(function* () {
			const root = yield* Effect.promise(() =>
				NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-pi-stop-")),
			);
			const binaryPath = writeFakeCli({
				directory: root,
				name: "pi",
				source: fakePiSource,
				env: { PI_TEST_LOG: NodePath.join(root, "rpc.jsonl") },
			});
			const adapter = yield* makePiAdapter(decodePiSettings({ binaryPath }), {
				instanceId,
				environment: { ...process.env },
				defaultCwd: root,
				compatibilityExtensionPath: "/tmp/compat.mjs",
			});
			const threadId = ThreadId.make("pi-stop-thread");
			yield* adapter.startSession({
				threadId,
				providerInstanceId: instanceId,
				runtimeMode: "full-access",
			});
			const seen: ProviderRuntimeEvent[] = [];
			const toolStarted = yield* Deferred.make<void>();
			const fiber = yield* Effect.forkChild(
				Stream.runForEach(adapter.streamEvents, (event) => {
					seen.push(event);
					return event.type === "item.started" && event.itemId === "hang-1"
						? Deferred.succeed(toolStarted, undefined).pipe(Effect.asVoid)
						: Effect.void;
				}),
			);
			const turn = yield* adapter.sendTurn({ threadId, input: "hang" });
			yield* Deferred.await(toolStarted);
			yield* adapter.stopSession(threadId);
			yield* Fiber.interrupt(fiber);

			const textItem = seen.find((event) => event.type === "content.delta")?.itemId;
			expect(
				seen.filter((event) => event.type === "item.completed").map((event) => event.itemId),
			).toEqual([textItem, "hang-1"]);
			expect(
				seen.find((event) => event.itemId === "hang-1" && event.type === "item.completed"),
			).toMatchObject({
				payload: { status: "failed" },
			});
			expect(seen.slice(-2)).toMatchObject([
				{ type: "turn.completed", turnId: turn.turnId, payload: { state: "cancelled" } },
				{ type: "session.exited" },
			]);
			expect(yield* adapter.hasSession(threadId)).toBe(false);
		}).pipe(Effect.scoped),
	);

	it.effect("keeps the assistant stop reason when a tool result message ends", () =>
		Effect.gen(function* () {
			const root = yield* Effect.promise(() =>
				NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-pi-toolresult-")),
			);
			const binaryPath = writeFakeCli({
				directory: root,
				name: "pi",
				source: fakePiSource,
				env: { PI_TEST_LOG: NodePath.join(root, "rpc.jsonl") },
			});
			const adapter = yield* makePiAdapter(decodePiSettings({ binaryPath }), {
				instanceId,
				environment: { ...process.env },
				defaultCwd: root,
				compatibilityExtensionPath: "/tmp/compat.mjs",
			});
			const threadId = ThreadId.make("pi-toolresult-thread");
			yield* adapter.startSession({
				threadId,
				providerInstanceId: instanceId,
				runtimeMode: "full-access",
			});
			const completed = yield* Deferred.make<ProviderRuntimeEvent>();
			const fiber = yield* Effect.forkChild(
				Stream.runForEach(adapter.streamEvents, (event) =>
					event.type === "turn.completed"
						? Deferred.succeed(completed, event).pipe(Effect.asVoid)
						: Effect.void,
				),
			);
			yield* adapter.sendTurn({ threadId, input: "tool-result-after-error" });
			expect(yield* Deferred.await(completed)).toMatchObject({
				payload: { state: "failed", stopReason: "error", errorMessage: "boom" },
			});
			yield* Fiber.interrupt(fiber);
		}).pipe(Effect.scoped),
	);

	it.effect(
		"does not double-complete when settlement precedes a delayed prompt acknowledgement",
		() =>
			Effect.gen(function* () {
				const root = yield* Effect.promise(() =>
					NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-pi-order-")),
				);
				const binaryPath = writeFakeCli({
					directory: root,
					name: "pi",
					source: fakePiSource,
					env: { PI_TEST_LOG: NodePath.join(root, "rpc.jsonl") },
				});
				const adapter = yield* makePiAdapter(decodePiSettings({ binaryPath }), {
					instanceId,
					environment: { ...process.env },
					defaultCwd: root,
					compatibilityExtensionPath: "/tmp/compat.mjs",
				});
				const threadId = ThreadId.make("pi-order-thread");
				yield* adapter.startSession({
					threadId,
					providerInstanceId: instanceId,
					runtimeMode: "full-access",
				});
				const seen: ProviderRuntimeEvent[] = [];
				const fiber = yield* Effect.forkChild(
					Stream.runForEach(adapter.streamEvents, (event) => Effect.sync(() => seen.push(event))),
				);

				yield* adapter.sendTurn({ threadId, input: "events-before-ack" });
				yield* Effect.yieldNow;
				yield* Fiber.interrupt(fiber);

				expect(seen.filter((event) => event.type === "turn.completed")).toHaveLength(1);
				expect((yield* adapter.listSessions())[0]?.status).toBe("ready");
			}).pipe(Effect.scoped),
	);
});
