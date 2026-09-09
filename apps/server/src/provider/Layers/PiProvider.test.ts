// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { PiSettings } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { writeFakeCli } from "../../testUtils/fakeCli.ts";
import { checkPiProviderStatus } from "./PiProvider.ts";

const decodePiSettings = Schema.decodeSync(PiSettings);

const source = String.raw`
import { appendFileSync } from "node:fs";
const args = process.argv.slice(2);
appendFileSync(process.env.PI_TEST_LOG, JSON.stringify(args) + "\n");
if (args.includes("--version")) {
  process.stdout.write("pi 1.2.3\n");
  process.exit(0);
}
let buffer = "";
const reply = (request, data) => process.stdout.write(JSON.stringify({ type: "response", command: request.type, success: true, id: request.id, data }) + "\n");
process.stdin.on("data", (chunk) => {
  buffer += chunk.toString("utf8");
  for (;;) {
    const newline = buffer.indexOf("\n");
    if (newline < 0) break;
    const line = buffer.slice(0, newline);
    buffer = buffer.slice(newline + 1);
    if (!line) continue;
    const request = JSON.parse(line);
    if (request.type === "get_state") reply(request, { model: { provider: "anthropic", id: "claude-sonnet" }, thinkingLevel: "high" });
    if (request.type === "get_available_models") reply(request, { models: [
      { provider: "anthropic", id: "claude-sonnet", name: "Claude Sonnet", reasoning: true, thinkingLevelMap: { minimal: null, xhigh: "xhigh" } },
      { provider: "openai", id: "gpt-fast", name: "GPT Fast", reasoning: false }
    ] });
    if (request.type === "get_commands") reply(request, { commands: [
      { name: "fix-tests", description: "Fix failing tests", source: "prompt", location: "project" },
      { name: "skill:brave-search", description: "Web search", source: "skill", location: "user" },
      { name: "session-name", source: "extension" },
      { name: "fix-tests", description: "dupe", source: "prompt", location: "user" }
    ] });
  }
});
`;

it.layer(NodeServices.layer)("PiProvider", (it) => {
	it.effect("discovers version, auth, models, defaults, and reasoning options over RPC", () =>
		Effect.gen(function* () {
			const root = yield* Effect.promise(() =>
				NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-pi-provider-")),
			);
			const log = NodePath.join(root, "launches.jsonl");
			const binaryPath = writeFakeCli({
				directory: root,
				name: "pi",
				source,
				env: { PI_TEST_LOG: log },
			});
			const snapshot = yield* checkPiProviderStatus(
				decodePiSettings({ enabled: true, binaryPath, launchArgs: "--name probe" }),
				{ ...process.env },
				root,
			);

			expect(snapshot).toMatchObject({
				displayName: "Pi",
				installed: true,
				version: "1.2.3",
				status: "ready",
				auth: { status: "authenticated" },
			});
			expect(snapshot.slashCommands).toEqual([
				{ name: "fix-tests", description: "Fix failing tests" },
				{ name: "skill:brave-search", description: "Web search" },
				{ name: "session-name" },
			]);
			expect(snapshot.models.map((model) => [model.slug, model.isDefault ?? false])).toEqual([
				["anthropic/claude-sonnet", true],
				["openai/gpt-fast", false],
			]);
			expect(snapshot.models[0]?.capabilities?.optionDescriptors?.[0]).toMatchObject({
				id: "reasoningEffort",
				currentValue: "high",
			});
			expect(snapshot.models[0]?.capabilities?.optionDescriptors?.[0]).toMatchObject({
				options: [{ id: "off" }, { id: "low" }, { id: "medium" }, { id: "high" }, { id: "xhigh" }],
			});
			const launches = (yield* Effect.promise(() => NodeFSP.readFile(log, "utf8")))
				.trim()
				.split("\n")
				.map((line) => JSON.parse(line));
			expect(launches).toEqual([
				["--version"],
				["--name", "probe", "--mode", "rpc", "--no-session"],
			]);
		}),
	);
});
