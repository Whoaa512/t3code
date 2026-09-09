import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";

import { ProviderAdapterRequestError } from "../Errors.ts";

export type PiRpcMessage = Readonly<Record<string, unknown>>;

export type PiRpcProcessEvent =
	| { readonly type: "message"; readonly message: PiRpcMessage }
	| {
			readonly type: "interactive_response";
			readonly message: PiRpcMessage;
			readonly complete: Effect.Effect<void>;
	  }
	| { readonly type: "protocol_error"; readonly detail: string }
	| { readonly type: "process_exit"; readonly exitCode: number };

export interface PiRpcProcess {
	readonly request: (
		command: PiRpcMessage,
	) => Effect.Effect<PiRpcMessage, ProviderAdapterRequestError>;
	readonly requestInteractive: (
		command: PiRpcMessage,
	) => Effect.Effect<PiRpcMessage, ProviderAdapterRequestError>;
	readonly send: (message: PiRpcMessage) => Effect.Effect<void, ProviderAdapterRequestError>;
	readonly events: Stream.Stream<PiRpcProcessEvent>;
	readonly close: Effect.Effect<void>;
}

export class PiJsonlDecoder {
	readonly #decoder = new TextDecoder("utf-8", { fatal: true });
	#buffer = "";

	push(chunk: Uint8Array): ReadonlyArray<string> {
		this.#buffer += this.#decoder.decode(chunk, { stream: true });
		return this.#takeLines();
	}

	finish(): ReadonlyArray<string> {
		this.#buffer += this.#decoder.decode();
		const lines = this.#takeLines();
		if (this.#buffer.length === 0) return lines;
		const trailing = this.#buffer;
		this.#buffer = "";
		return [...lines, trailing];
	}

	#takeLines(): ReadonlyArray<string> {
		const lines: string[] = [];
		for (;;) {
			const newline = this.#buffer.indexOf("\n");
			if (newline < 0) return lines;
			const line = this.#buffer.slice(0, newline).replace(/\r$/u, "");
			this.#buffer = this.#buffer.slice(newline + 1);
			if (line.length > 0) lines.push(line);
		}
	}
}

function parseMessage(line: string): PiRpcMessage {
	const parsed: unknown = JSON.parse(line);
	if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
		throw new TypeError("Pi RPC message must be a JSON object.");
	}
	return parsed as PiRpcMessage;
}

export const makePiRpcProcess = Effect.fn("makePiRpcProcess")(function* (options: {
	readonly binaryPath: string;
	readonly args: ReadonlyArray<string>;
	readonly cwd?: string | undefined;
	readonly env: NodeJS.ProcessEnv;
}): Effect.fn.Return<
	PiRpcProcess,
	ProviderAdapterRequestError,
	ChildProcessSpawner.ChildProcessSpawner | Scope.Scope
> {
	const scope = yield* Scope.Scope;
	const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
	const spawnCommand = yield* resolveSpawnCommand(options.binaryPath, options.args, {
		env: options.env,
		extendEnv: false,
	}).pipe(
		Effect.mapError(
			(cause) =>
				new ProviderAdapterRequestError({
					provider: "pi",
					method: "spawn",
					detail: `Could not resolve Pi command '${options.binaryPath}'.`,
					cause,
				}),
		),
	);
	const child = yield* spawner
		.spawn(
			ChildProcess.make(spawnCommand.command, spawnCommand.args, {
				...(options.cwd ? { cwd: options.cwd } : {}),
				env: options.env,
				extendEnv: false,
				shell: spawnCommand.shell,
				stdin: { stream: "pipe", endOnDone: false },
				stdout: "pipe",
				stderr: "pipe",
				forceKillAfter: "2 seconds",
			}),
		)
		.pipe(
			Effect.provideService(Scope.Scope, scope),
			Effect.mapError(
				(cause) =>
					new ProviderAdapterRequestError({
						provider: "pi",
						method: "spawn",
						detail: `Could not start Pi command '${options.binaryPath}'.`,
						cause,
					}),
			),
		);

	const events = yield* Effect.acquireRelease(Queue.unbounded<PiRpcProcessEvent>(), Queue.shutdown);
	const pending = new Map<
		string,
		{
			readonly deferred: Deferred.Deferred<PiRpcMessage, ProviderAdapterRequestError>;
			readonly interactive: boolean;
		}
	>();
	let nextRequestId = 0;
	let terminalDetail: string | undefined;

	const failPending = (detail: string) =>
		Effect.sync(() => {
			terminalDetail = detail;
		}).pipe(
			Effect.andThen(
				Effect.forEach(
					[...pending.values()],
					({ deferred }) =>
						Deferred.fail(
							deferred,
							new ProviderAdapterRequestError({ provider: "pi", method: "rpc", detail }),
						),
					{ discard: true },
				),
			),
			Effect.tap(() => Effect.sync(() => pending.clear())),
		);

	const handleLine = (line: string) =>
		Effect.try({
			try: () => parseMessage(line),
			catch: (cause) => String(cause),
		}).pipe(
			Effect.matchEffect({
				onFailure: (detail) =>
					Effect.all([
						Queue.offer(events, { type: "protocol_error", detail }),
						failPending(`Pi emitted invalid RPC JSON: ${detail}`),
						child.kill({ forceKillAfter: "1 second" }).pipe(Effect.ignore),
					]).pipe(Effect.asVoid),
				onSuccess: (message) => {
					if (message.type === "response" && typeof message.id === "string") {
						const request = pending.get(message.id);
						if (request) {
							pending.delete(message.id);
							if (request.interactive) {
								return Queue.offer(events, {
									type: "interactive_response",
									message,
									complete: Deferred.succeed(request.deferred, message).pipe(Effect.asVoid),
								}).pipe(Effect.asVoid);
							}
							return Deferred.succeed(request.deferred, message).pipe(Effect.asVoid);
						}
					}
					return Queue.offer(events, { type: "message", message }).pipe(Effect.asVoid);
				},
			}),
		);

	const decoder = new PiJsonlDecoder();
	yield* Stream.runForEach(child.stdout, (chunk) =>
		Effect.forEach(decoder.push(chunk), handleLine, { discard: true }),
	).pipe(
		Effect.ensuring(Effect.forEach(decoder.finish(), handleLine, { discard: true })),
		Effect.catchCause((cause) =>
			Queue.offer(events, { type: "protocol_error", detail: String(cause) }).pipe(Effect.asVoid),
		),
		Effect.forkIn(scope),
	);
	yield* Stream.runDrain(child.stderr).pipe(Effect.ignore, Effect.forkIn(scope));
	yield* child.exitCode.pipe(
		Effect.flatMap((code) =>
			Effect.all([
				Queue.offer(events, { type: "process_exit", exitCode: Number(code) }),
				failPending(`Pi RPC process exited with code ${Number(code)}.`),
			]),
		),
		Effect.ignore,
		Effect.forkIn(scope),
	);

	const send = (message: PiRpcMessage) =>
		Stream.run(Stream.encodeText(Stream.make(`${JSON.stringify(message)}\n`)), child.stdin).pipe(
			Effect.mapError(
				(cause) =>
					new ProviderAdapterRequestError({
						provider: "pi",
						method: typeof message.type === "string" ? message.type : "rpc",
						detail: "Could not write to Pi RPC stdin.",
						cause,
					}),
			),
		);

	const requestWithDeadline = (command: PiRpcMessage, bounded: boolean) =>
		Effect.gen(function* () {
			if (terminalDetail) {
				return yield* new ProviderAdapterRequestError({
					provider: "pi",
					method: typeof command.type === "string" ? command.type : "rpc",
					detail: terminalDetail,
				});
			}
			const id = `t3-${++nextRequestId}`;
			const deferred = yield* Deferred.make<PiRpcMessage, ProviderAdapterRequestError>();
			pending.set(id, { deferred, interactive: !bounded });
			yield* send({ ...command, id }).pipe(
				Effect.tapError(() => Effect.sync(() => pending.delete(id))),
			);
			const response = bounded
				? yield* Deferred.await(deferred).pipe(
						Effect.timeoutOption("30 seconds"),
						Effect.flatMap((result) => {
							if (Option.isSome(result)) return Effect.succeed(result.value);
							return child.kill({ forceKillAfter: "1 second" }).pipe(
								Effect.ignore,
								Effect.andThen(
									Effect.fail(
										new ProviderAdapterRequestError({
											provider: "pi",
											method: typeof command.type === "string" ? command.type : "rpc",
											detail: "Pi RPC request timed out.",
										}),
									),
								),
							);
						}),
					)
				: yield* Deferred.await(deferred);
			if (response.success !== false) return response;
			return yield* new ProviderAdapterRequestError({
				provider: "pi",
				method: typeof command.type === "string" ? command.type : "rpc",
				detail:
					typeof response.error === "string" ? response.error : "Pi rejected the RPC request.",
			});
		});

	const request = (command: PiRpcMessage) => requestWithDeadline(command, true);
	const requestInteractive = (command: PiRpcMessage) => requestWithDeadline(command, false);

	return {
		request,
		requestInteractive,
		send,
		events: Stream.fromQueue(events),
		close: child.kill({ forceKillAfter: "1 second" }).pipe(Effect.ignore),
	} satisfies PiRpcProcess;
});
