import type { CustomModelSetting, PiSettings, ServerProviderModel } from "@t3tools/contracts";
import { createModelCapabilities } from "@t3tools/shared/model";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import { tokenizeCliArgs } from "@t3tools/shared/cliArgs";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";

import {
	buildServerProvider,
	isCommandMissingCause,
	parseGenericCliVersion,
	providerModelsFromSettings,
	spawnAndCollect,
	type ServerProviderDraft,
} from "../providerSnapshot.ts";
import { makePiRpcProcess, type PiRpcMessage } from "../pi/PiRpc.ts";

const PRESENTATION = {
	displayName: "Pi",
	badgeLabel: "Early Access",
	showInteractionModeToggle: false,
} as const;
const EMPTY_CAPABILITIES = createModelCapabilities({ optionDescriptors: [] });
const THINKING_LEVELS = ["off", "minimal", "low", "medium", "high", "xhigh", "max"] as const;

function isRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

function modelsFromResponse(
	response: PiRpcMessage,
	currentModel: string | undefined,
	currentThinking: string | undefined,
): ReadonlyArray<ServerProviderModel> {
	if (!isRecord(response.data) || !Array.isArray(response.data.models)) return [];
	const seen = new Set<string>();
	return response.data.models.flatMap((model) => {
		if (!isRecord(model) || typeof model.provider !== "string" || typeof model.id !== "string") {
			return [];
		}
		const slug = `${model.provider}/${model.id}`;
		if (seen.has(slug)) return [];
		seen.add(slug);
		const thinkingLevelMap = isRecord(model.thinkingLevelMap) ? model.thinkingLevelMap : {};
		const supportedThinkingLevels =
			model.reasoning === true
				? THINKING_LEVELS.filter((level) => {
						const mapped = thinkingLevelMap[level];
						if (mapped === null) return false;
						if (level === "xhigh" || level === "max") return typeof mapped === "string";
						return true;
					})
				: [];
		const capabilities = createModelCapabilities({
			optionDescriptors:
				supportedThinkingLevels.length === 0
					? []
					: [
							{
								id: "reasoningEffort",
								label: "Reasoning",
								type: "select",
								options: supportedThinkingLevels.map((id) => ({
									id,
									label: id === "xhigh" ? "Extra high" : id[0]!.toUpperCase() + id.slice(1),
								})),
								...(slug === currentModel &&
								currentThinking &&
								supportedThinkingLevels.some((level) => level === currentThinking)
									? { currentValue: currentThinking }
									: {}),
							},
						],
		});
		return [
			{
				slug,
				name: typeof model.name === "string" && model.name.trim() ? model.name : model.id,
				subProvider: model.provider,
				isCustom: false,
				...(slug === currentModel ? { isDefault: true } : {}),
				capabilities,
			},
		];
	});
}

function fallbackModels(customModels: ReadonlyArray<CustomModelSetting>) {
	return providerModelsFromSettings([], customModels, EMPTY_CAPABILITIES);
}

export const buildInitialPiProviderSnapshot = (
	settings: PiSettings,
): Effect.Effect<ServerProviderDraft> =>
	Effect.gen(function* () {
		const checkedAt = DateTime.formatIso(yield* DateTime.now);
		return buildServerProvider({
			presentation: PRESENTATION,
			enabled: settings.enabled,
			checkedAt,
			models: fallbackModels(settings.customModels),
			probe: settings.enabled
				? {
						installed: true,
						version: null,
						status: "warning",
						auth: { status: "unknown" },
						message: "Checking Pi CLI availability...",
					}
				: {
						installed: false,
						version: null,
						status: "warning",
						auth: { status: "unknown" },
						message: "Pi is disabled in T3 Code settings.",
					},
		});
	});

const runVersion = (settings: PiSettings, env: NodeJS.ProcessEnv, cwd: string) =>
	Effect.gen(function* () {
		const spawn = yield* resolveSpawnCommand(settings.binaryPath, ["--version"], {
			env,
			extendEnv: false,
		});
		return yield* spawnAndCollect(
			settings.binaryPath,
			ChildProcess.make(spawn.command, spawn.args, {
				cwd,
				env,
				extendEnv: false,
				shell: spawn.shell,
			}),
		);
	});

const probeModels = (settings: PiSettings, env: NodeJS.ProcessEnv, cwd: string) =>
	Effect.scoped(
		Effect.gen(function* () {
			const rpc = yield* makePiRpcProcess({
				binaryPath: settings.binaryPath,
				args: [...tokenizeCliArgs(settings.launchArgs), "--mode", "rpc", "--no-session"],
				cwd,
				env,
			});
			const state = yield* rpc.request({ type: "get_state" });
			const available = yield* rpc.request({ type: "get_available_models" });
			yield* rpc.close;
			const data = isRecord(state.data) ? state.data : {};
			const current =
				isRecord(data.model) &&
				typeof data.model.provider === "string" &&
				typeof data.model.id === "string"
					? `${data.model.provider}/${data.model.id}`
					: undefined;
			const currentThinking =
				typeof data.thinkingLevel === "string" ? data.thinkingLevel : undefined;
			return modelsFromResponse(available, current, currentThinking);
		}),
	);

export const checkPiProviderStatus = Effect.fn("checkPiProviderStatus")(function* (
	settings: PiSettings,
	env: NodeJS.ProcessEnv,
	cwd: string,
): Effect.fn.Return<ServerProviderDraft, never, ChildProcessSpawner.ChildProcessSpawner> {
	const checkedAt = DateTime.formatIso(yield* DateTime.now);
	const fallback = fallbackModels(settings.customModels);
	if (!settings.enabled) return yield* buildInitialPiProviderSnapshot(settings);

	const versionResult = yield* runVersion(settings, env, cwd).pipe(
		Effect.timeoutOption("4 seconds"),
		Effect.result,
	);
	if (Result.isFailure(versionResult)) {
		const missing = isCommandMissingCause(versionResult.failure);
		return buildServerProvider({
			presentation: PRESENTATION,
			enabled: true,
			checkedAt,
			models: fallback,
			probe: {
				installed: !missing,
				version: null,
				status: "error",
				auth: { status: "unknown" },
				message: missing
					? "Pi CLI (`pi`) is not installed or not on PATH."
					: "Failed to execute the Pi CLI health check.",
			},
		});
	}
	if (Option.isNone(versionResult.success)) {
		return buildServerProvider({
			presentation: PRESENTATION,
			enabled: true,
			checkedAt,
			models: fallback,
			probe: {
				installed: true,
				version: null,
				status: "error",
				auth: { status: "unknown" },
				message: "Pi CLI timed out during its version check.",
			},
		});
	}
	const versionOutput = versionResult.success.value;
	const version = parseGenericCliVersion(`${versionOutput.stdout}\n${versionOutput.stderr}`);
	if (versionOutput.code !== 0) {
		return buildServerProvider({
			presentation: PRESENTATION,
			enabled: true,
			checkedAt,
			models: fallback,
			probe: {
				installed: true,
				version,
				status: "error",
				auth: { status: "unknown" },
				message: "Pi CLI is installed but failed to run.",
			},
		});
	}

	const discovered = yield* probeModels(settings, env, cwd).pipe(
		Effect.timeoutOption("10 seconds"),
		Effect.result,
	);
	const models =
		Result.isSuccess(discovered) && Option.isSome(discovered.success)
			? providerModelsFromSettings(
					discovered.success.value,
					settings.customModels,
					EMPTY_CAPABILITIES,
				)
			: fallback;
	const modelProbeSucceeded = Result.isSuccess(discovered) && Option.isSome(discovered.success);
	return buildServerProvider({
		presentation: PRESENTATION,
		enabled: true,
		checkedAt,
		models,
		probe: {
			installed: true,
			version,
			status: modelProbeSucceeded ? "ready" : "warning",
			auth:
				models.length > 0
					? { status: "authenticated", type: "cached_token", label: "Pi" }
					: { status: "unknown" },
			...(!modelProbeSucceeded ? { message: "Pi is installed, but model discovery failed." } : {}),
		},
	});
});
