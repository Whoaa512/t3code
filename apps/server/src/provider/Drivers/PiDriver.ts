import { PiSettings, ProviderDriverKind } from "@t3tools/contracts";
import * as Crypto from "effect/Crypto";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { ChildProcessSpawner } from "effect/unstable/process";

import * as BackgroundPolicy from "../../background/BackgroundPolicy.ts";
import { ServerConfig } from "../../config.ts";
import { ServerSettingsService } from "../../serverSettings.ts";
import { makePiTextGeneration } from "../../textGeneration/PiTextGeneration.ts";
import { ProviderDriverError } from "../Errors.ts";
import { makePiAdapter, piProcessEnvironment } from "../Layers/PiAdapter.ts";
import {
	buildInitialPiProviderSnapshot,
	checkPiProviderStatus,
	probePiSlashCommands,
} from "../Layers/PiProvider.ts";
import { makeManagedServerProvider } from "../makeManagedServerProvider.ts";
import { makeManualOnlyProviderMaintenanceCapabilities } from "../providerMaintenance.ts";
import { PI_COMPATIBILITY_EXTENSION_SOURCE } from "../pi/PiCompatibilityExtension.ts";
import {
	defaultProviderContinuationIdentity,
	type ProviderDriver,
	type ProviderInstance,
} from "../ProviderDriver.ts";
import { mergeProviderInstanceEnvironment } from "../ProviderInstanceEnvironment.ts";
import {
	haveProviderSnapshotSettingsChanged,
	makeProviderSnapshotSettingsSource,
	type ProviderSnapshotSettings,
} from "../providerUpdateSettings.ts";
import { withInstanceIdentity } from "./instanceIdentity.ts";

const DRIVER_KIND = ProviderDriverKind.make("pi");
const decodePiSettings = Schema.decodeSync(PiSettings);
const MAINTENANCE = makeManualOnlyProviderMaintenanceCapabilities({
	provider: DRIVER_KIND,
	packageName: null,
});

export type PiDriverEnv =
	| BackgroundPolicy.BackgroundPolicy
	| ChildProcessSpawner.ChildProcessSpawner
	| Crypto.Crypto
	| FileSystem.FileSystem
	| Path.Path
	| ServerConfig
	| ServerSettingsService;

export const PiDriver: ProviderDriver<PiSettings, PiDriverEnv> = {
	driverKind: DRIVER_KIND,
	metadata: { displayName: "Pi", supportsMultipleInstances: true },
	configSchema: PiSettings,
	defaultConfig: () => decodePiSettings({}),
	create: ({ instanceId, displayName, accentColor, environment, enabled, config }) =>
		Effect.gen(function* () {
			const fs = yield* FileSystem.FileSystem;
			const path = yield* Path.Path;
			const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
			const serverSettings = yield* ServerSettingsService;
			const { cwd } = yield* ServerConfig;
			const effectiveConfig = { ...config, enabled } satisfies PiSettings;
			const processEnv = piProcessEnvironment(mergeProviderInstanceEnvironment(environment));
			const continuationIdentity = defaultProviderContinuationIdentity({
				driverKind: DRIVER_KIND,
				instanceId,
			});
			const stampIdentity = withInstanceIdentity({
				instanceId,
				driverKind: DRIVER_KIND,
				displayName,
				accentColor,
				continuationGroupKey: continuationIdentity.continuationKey,
			});

			const extensionDirectory = yield* fs
				.makeTempDirectoryScoped({ prefix: "t3-pi-extension-" })
				.pipe(
					Effect.mapError(
						(cause) =>
							new ProviderDriverError({
								driver: DRIVER_KIND,
								instanceId,
								detail: "Could not create the Pi compatibility extension directory.",
								cause,
							}),
					),
				);
			const extensionPath = path.join(extensionDirectory, "t3-compat.mjs");
			yield* fs.writeFileString(extensionPath, PI_COMPATIBILITY_EXTENSION_SOURCE).pipe(
				Effect.mapError(
					(cause) =>
						new ProviderDriverError({
							driver: DRIVER_KIND,
							instanceId,
							detail: "Could not write the Pi compatibility extension.",
							cause,
						}),
				),
			);

			const adapter = yield* makePiAdapter(effectiveConfig, {
				instanceId,
				environment: processEnv,
				defaultCwd: cwd,
				compatibilityExtensionPath: extensionPath,
			});
			const checkProvider = checkPiProviderStatus(effectiveConfig, processEnv, cwd).pipe(
				Effect.map(stampIdentity),
				Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
			);
			const snapshotSettings = makeProviderSnapshotSettingsSource(effectiveConfig, serverSettings);
			const snapshot = yield* makeManagedServerProvider<ProviderSnapshotSettings<PiSettings>>({
				resolveMaintenance: () => Effect.succeed(MAINTENANCE),
				getSettings: snapshotSettings.getSettings,
				streamSettings: snapshotSettings.streamSettings,
				haveSettingsChanged: haveProviderSnapshotSettingsChanged,
				initialSnapshot: (settings) =>
					buildInitialPiProviderSnapshot(settings.provider).pipe(Effect.map(stampIdentity)),
				checkProvider,
			}).pipe(
				Effect.mapError(
					(cause) =>
						new ProviderDriverError({
							driver: DRIVER_KIND,
							instanceId,
							detail: `Failed to build Pi snapshot: ${cause.message}`,
							cause,
						}),
				),
			);

			const snapshotForCwd = (workspaceCwd: string) =>
				!effectiveConfig.enabled
					? snapshot.getSnapshot
					: Effect.all([
							snapshot.getSnapshot,
							probePiSlashCommands(effectiveConfig, processEnv, workspaceCwd).pipe(
								Effect.timeout("10 seconds"),
								Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
								Effect.mapError(
									(cause) =>
										new ProviderDriverError({
											driver: DRIVER_KIND,
											instanceId,
											detail: `Failed to discover Pi commands for '${workspaceCwd}'`,
											cause,
										}),
								),
							),
						]).pipe(
							Effect.map(([machineSnapshot, slashCommands]) => ({
								...machineSnapshot,
								slashCommands,
							})),
						);

			return {
				instanceId,
				driverKind: DRIVER_KIND,
				continuationIdentity,
				displayName,
				accentColor,
				enabled,
				snapshot,
				snapshotForCwd,
				refreshModels: () =>
					snapshot.refresh.pipe(
						Effect.asVoid,
						Effect.mapError(
							(cause) =>
								new ProviderDriverError({
									driver: DRIVER_KIND,
									instanceId,
									detail: "Failed to refresh Pi models.",
									cause,
								}),
						),
					),
				adapter,
				textGeneration: makePiTextGeneration(),
			} satisfies ProviderInstance;
		}),
};
