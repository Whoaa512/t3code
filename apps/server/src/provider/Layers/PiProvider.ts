import type { PiSettings, ServerProvider, ServerProviderModel } from "@t3tools/contracts";
import { Effect, Equal, Layer, Option, Result, Stream } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";

import {
	buildServerProvider,
	DEFAULT_TIMEOUT_MS,
	detailFromResult,
	isCommandMissingCause,
	parseGenericCliVersion,
	providerModelsFromSettings,
	spawnAndCollect,
} from "../providerSnapshot";
import { makeManagedServerProvider } from "../makeManagedServerProvider";
import { PiProvider } from "../Services/PiProvider";
import { ServerSettingsError, ServerSettingsService } from "../../serverSettings";

const PROVIDER = "pi" as const;
const BUILT_IN_MODELS: ReadonlyArray<ServerProviderModel> = [
	{
		slug: "anthropic/claude-sonnet-4-20250514",
		name: "Claude Sonnet 4",
		isCustom: false,
		capabilities: {
			reasoningEffortLevels: [
				{ value: "low", label: "Low" },
				{ value: "medium", label: "Medium" },
				{ value: "high", label: "High", isDefault: true },
			],
			supportsFastMode: false,
			supportsThinkingToggle: false,
			contextWindowOptions: [],
			promptInjectedEffortLevels: [],
		},
	},
	{
		slug: "anthropic/claude-opus-4-20250514",
		name: "Claude Opus 4",
		isCustom: false,
		capabilities: {
			reasoningEffortLevels: [
				{ value: "low", label: "Low" },
				{ value: "medium", label: "Medium" },
				{ value: "high", label: "High", isDefault: true },
			],
			supportsFastMode: false,
			supportsThinkingToggle: false,
			contextWindowOptions: [],
			promptInjectedEffortLevels: [],
		},
	},
	{
		slug: "anthropic/claude-haiku-4-5-20251001",
		name: "Claude Haiku 4.5",
		isCustom: false,
		capabilities: {
			reasoningEffortLevels: [],
			supportsFastMode: false,
			supportsThinkingToggle: true,
			contextWindowOptions: [],
			promptInjectedEffortLevels: [],
		},
	},
	{
		slug: "google/gemini-2.5-pro",
		name: "Gemini 2.5 Pro",
		isCustom: false,
		capabilities: {
			reasoningEffortLevels: [
				{ value: "low", label: "Low" },
				{ value: "medium", label: "Medium" },
				{ value: "high", label: "High", isDefault: true },
			],
			supportsFastMode: false,
			supportsThinkingToggle: false,
			contextWindowOptions: [],
			promptInjectedEffortLevels: [],
		},
	},
	{
		slug: "google/gemini-2.5-flash",
		name: "Gemini 2.5 Flash",
		isCustom: false,
		capabilities: {
			reasoningEffortLevels: [
				{ value: "low", label: "Low" },
				{ value: "medium", label: "Medium" },
				{ value: "high", label: "High", isDefault: true },
			],
			supportsFastMode: false,
			supportsThinkingToggle: false,
			contextWindowOptions: [],
			promptInjectedEffortLevels: [],
		},
	},
	{
		slug: "openai/gpt-4.1",
		name: "GPT-4.1",
		isCustom: false,
		capabilities: {
			reasoningEffortLevels: [],
			supportsFastMode: false,
			supportsThinkingToggle: false,
			contextWindowOptions: [],
			promptInjectedEffortLevels: [],
		},
	},
];

const runPiCommand = (args: ReadonlyArray<string>) =>
	Effect.gen(function* () {
		const piSettings = yield* Effect.service(ServerSettingsService).pipe(
			Effect.flatMap((service) => service.getSettings),
			Effect.map((settings) => settings.providers.pi),
		);
		const command = ChildProcess.make(piSettings.binaryPath, [...args], {
			shell: process.platform === "win32",
		});
		return yield* spawnAndCollect(piSettings.binaryPath, command);
	});

export const checkPiProviderStatus = Effect.fn("checkPiProviderStatus")(
	function* (): Effect.fn.Return<
		ServerProvider,
		ServerSettingsError,
		ChildProcessSpawner.ChildProcessSpawner | ServerSettingsService
	> {
		const piSettings = yield* Effect.service(ServerSettingsService).pipe(
			Effect.flatMap((service) => service.getSettings),
			Effect.map((settings) => settings.providers.pi),
		);
		const checkedAt = new Date().toISOString();
		const models = providerModelsFromSettings(BUILT_IN_MODELS, PROVIDER, piSettings.customModels);

		if (!piSettings.enabled) {
			return buildServerProvider({
				provider: PROVIDER,
				enabled: false,
				checkedAt,
				models,
				probe: {
					installed: false,
					version: null,
					status: "warning",
					authStatus: "unknown",
					message: "Pi is disabled in T3 Code settings.",
				},
			});
		}

		const versionProbe = yield* runPiCommand(["--version"]).pipe(
			Effect.timeoutOption(DEFAULT_TIMEOUT_MS),
			Effect.result,
		);

		if (Result.isFailure(versionProbe)) {
			const error = versionProbe.failure;
			return buildServerProvider({
				provider: PROVIDER,
				enabled: piSettings.enabled,
				checkedAt,
				models,
				probe: {
					installed: !isCommandMissingCause(error),
					version: null,
					status: "error",
					authStatus: "unknown",
					message: isCommandMissingCause(error)
						? "Pi CLI (`pi`) is not installed or not on PATH."
						: `Failed to execute Pi CLI health check: ${error instanceof Error ? error.message : String(error)}.`,
				},
			});
		}

		if (Option.isNone(versionProbe.success)) {
			return buildServerProvider({
				provider: PROVIDER,
				enabled: piSettings.enabled,
				checkedAt,
				models,
				probe: {
					installed: true,
					version: null,
					status: "error",
					authStatus: "unknown",
					message: "Pi CLI is installed but failed to run. Timed out while running command.",
				},
			});
		}

		const version = versionProbe.success.value;
		const parsedVersion = parseGenericCliVersion(`${version.stdout}\n${version.stderr}`);
		if (version.code !== 0) {
			const detail = detailFromResult(version);
			return buildServerProvider({
				provider: PROVIDER,
				enabled: piSettings.enabled,
				checkedAt,
				models,
				probe: {
					installed: true,
					version: parsedVersion,
					status: "error",
					authStatus: "unknown",
					message: detail
						? `Pi CLI is installed but failed to run. ${detail}`
						: "Pi CLI is installed but failed to run.",
				},
			});
		}

		return buildServerProvider({
			provider: PROVIDER,
			enabled: piSettings.enabled,
			checkedAt,
			models,
			probe: {
				installed: true,
				version: parsedVersion,
				status: "ready",
				authStatus: "authenticated",
			},
		});
	},
);

export const PiProviderLive = Layer.effect(
	PiProvider,
	Effect.gen(function* () {
		const serverSettings = yield* ServerSettingsService;
		const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

		const checkProvider = checkPiProviderStatus().pipe(
			Effect.provideService(ServerSettingsService, serverSettings),
			Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
		);

		return yield* makeManagedServerProvider<PiSettings>({
			getSettings: serverSettings.getSettings.pipe(
				Effect.map((settings) => settings.providers.pi),
				Effect.orDie,
			),
			streamSettings: serverSettings.streamChanges.pipe(
				Stream.map((settings) => settings.providers.pi),
			),
			haveSettingsChanged: (previous, next) => !Equal.equals(previous, next),
			checkProvider,
		});
	}),
);
