import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";

import { collectProcessOutput } from "./command.ts";
import { SshCommandError } from "./errors.ts";

/**
 * AirDev Workspaces are reached through an `ssh -G`-visible ProxyCommand of
 * the form `yak ws ssh %h --user <ldap> --proxy-command ...`. That proxy path
 * refuses to resume a paused workspace, so a cold connect fails with an opaque
 * "Connection closed". Running the non-proxy `yak ws ssh ... -- true` first
 * resumes the workspace (if needed) and waits until sshd is reachable.
 */
export interface AirdevWorkspaceTarget {
	readonly yakPath: string;
	readonly username: string | null;
	readonly controlPlaneHost: string | null;
}

const WAKE_TIMEOUT_MS = 5 * 60_000;

export function parseAirdevWorkspaceTarget(sshResolveStdout: string): AirdevWorkspaceTarget | null {
	const line = sshResolveStdout
		.split(/\r?\n/u)
		.map((entry) => entry.trim())
		.find((entry) => /^proxycommand\s+/iu.test(entry));
	if (!line) {
		return null;
	}
	const tokens = line.replace(/^proxycommand\s+/iu, "").split(/\s+/u);
	const [yakPath, ws, ssh] = tokens;
	if (!yakPath || !/(^|\/)yak$/u.test(yakPath) || ws !== "ws" || ssh !== "ssh") {
		return null;
	}
	if (!tokens.includes("--proxy-command")) {
		return null;
	}
	const flagValue = (flag: string): string | null => {
		const index = tokens.indexOf(flag);
		return index >= 0 ? (tokens[index + 1] ?? null) : null;
	};
	return {
		yakPath,
		username: flagValue("--user"),
		controlPlaneHost: flagValue("--control-plane-host"),
	};
}

export function buildAirdevWakeArgs(alias: string, target: AirdevWorkspaceTarget): string[] {
	return [
		"ws",
		"ssh",
		alias,
		"--hostname-arg",
		"--silent",
		...(target.username ? ["--user", target.username] : []),
		...(target.controlPlaneHost ? ["--control-plane-host", target.controlPlaneHost] : []),
		"--",
		"true",
	];
}

export const wakeAirdevWorkspace = Effect.fn("ssh/airdev.wakeAirdevWorkspace")(function* (
	alias: string,
	target: AirdevWorkspaceTarget,
): Effect.fn.Return<void, SshCommandError, ChildProcessSpawner.ChildProcessSpawner> {
	const args = buildAirdevWakeArgs(alias, target);
	const command = [target.yakPath, ...args];
	yield* Effect.logInfo("ssh.airdev.wake.start", { alias, command });
	const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
	const failed = (
		message: string,
		extra?: { exitCode?: number; stderr?: string; cause?: unknown },
	) =>
		new SshCommandError({
			command,
			exitCode: extra?.exitCode ?? null,
			stderr: extra?.stderr ?? "",
			message,
			...(extra?.cause === undefined ? {} : { cause: extra.cause }),
		});

	const result = yield* Effect.scoped(
		Effect.gen(function* () {
			const child = yield* spawner
				.spawn(ChildProcess.make(target.yakPath, args, { extendEnv: true }))
				.pipe(
					Effect.mapError((cause) =>
						failed(`Failed to run yak to wake AirDev workspace ${alias}.`, { cause }),
					),
				);
			return yield* Effect.all(
				[
					collectProcessOutput(child.stdout),
					collectProcessOutput(child.stderr),
					child.exitCode.pipe(Effect.map(Number)),
				],
				{ concurrency: "unbounded" },
			).pipe(
				Effect.mapError((cause) =>
					failed(`Failed while waking AirDev workspace ${alias}.`, { cause }),
				),
			);
		}),
	).pipe(Effect.timeoutOption(Duration.millis(WAKE_TIMEOUT_MS)));

	if (Option.isNone(result)) {
		return yield* failed(
			`AirDev workspace ${alias} did not become ready within ${WAKE_TIMEOUT_MS / 1000}s.`,
		);
	}
	const [stdout, stderr, exitCode] = result.value;
	if (exitCode !== 0) {
		yield* Effect.logWarning("ssh.airdev.wake.failed", { alias, exitCode, stdout, stderr });
		return yield* failed(
			stderr.trim() || stdout.trim() || `yak exited with ${exitCode} while waking ${alias}.`,
			{ exitCode, stderr },
		);
	}
	yield* Effect.logInfo("ssh.airdev.wake.succeeded", { alias });
});
