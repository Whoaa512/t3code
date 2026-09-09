import { describe, expect, it } from "vite-plus/test";

import { PI_COMPATIBILITY_EXTENSION_SOURCE } from "./PiCompatibilityExtension.ts";

interface ToolDefinition {
	readonly name: string;
	readonly execute: (...args: any[]) => Promise<any>;
}

function loadTools() {
	const tools = new Map<string, ToolDefinition>();
	let onSessionStart: (() => void) | undefined;
	const factory = new Function(
		`${PI_COMPATIBILITY_EXTENSION_SOURCE.replace("export default function", "function")}; return t3PiCompatibility;`,
	)() as (pi: { registerTool: (tool: ToolDefinition) => void }) => void;
	factory({
		registerTool: (tool) => tools.set(tool.name, tool),
		on: (event: string, handler: () => void) => {
			if (event === "session_start") onSessionStart = handler;
		},
	});
	if (!onSessionStart) throw new Error("session_start handler was not registered");
	onSessionStart();
	return tools;
}

function questionnaire() {
	const tool = loadTools().get("questionnaire");
	if (!tool) throw new Error("questionnaire tool was not registered");
	return tool;
}

describe("Pi compatibility extension", () => {
	it("registers RPC-safe question tools", () => {
		expect([...loadTools().keys()]).toEqual(["question", "questionnaire"]);
	});

	it("preserves structured values for multiple selections", async () => {
		const selections = ["[ ] Alpha", "[ ] Beta", "Done selecting"];
		const result = await questionnaire().execute(
			"call",
			{
				questions: [
					{
						id: "scope",
						prompt: "Pick scopes",
						multiSelect: true,
						allowOther: false,
						options: [
							{ value: "alpha-value", label: "Alpha" },
							{ value: "beta-value", label: "Beta" },
						],
					},
				],
			},
			undefined,
			undefined,
			{ ui: { select: async () => selections.shift() } },
		);

		expect(result.details.answers).toEqual([
			{
				id: "scope",
				value: "alpha-value, beta-value",
				label: "Alpha, Beta",
				wasCustom: false,
				values: ["alpha-value", "beta-value"],
				labels: ["Alpha", "Beta"],
				indices: [1, 2],
			},
		]);
		expect(result.details.cancelled).toBe(false);
	});

	it("supports custom multi-select values when allowOther is enabled", async () => {
		const selections = ["Type something.", "Done selecting"];
		const result = await questionnaire().execute(
			"call",
			{
				questions: [
					{
						id: "scope",
						prompt: "Pick scopes",
						multiSelect: true,
						options: [{ value: "alpha-value", label: "Alpha" }],
					},
				],
			},
			undefined,
			undefined,
			{
				ui: {
					select: async () => selections.shift(),
					input: async () => "custom-value",
				},
			},
		);

		expect(result.details.answers[0]).toMatchObject({
			value: "custom-value",
			wasCustom: true,
			values: ["custom-value"],
		});
	});

	it("returns partial answers when a later multi-select is cancelled", async () => {
		const selections: Array<string | undefined> = ["Alpha", undefined];
		const result = await questionnaire().execute(
			"call",
			{
				questions: [
					{
						id: "first",
						prompt: "First",
						options: [{ value: "alpha-value", label: "Alpha" }],
					},
					{
						id: "second",
						prompt: "Second",
						multiSelect: true,
						options: [{ value: "beta-value", label: "Beta" }],
					},
				],
			},
			undefined,
			undefined,
			{ ui: { select: async () => selections.shift() } },
		);

		expect(result.content[0]?.text).toBe("User cancelled the questionnaire");
		expect(result.details).toMatchObject({
			answers: [{ id: "first", value: "alpha-value", label: "Alpha" }],
			cancelled: true,
		});
	});
});
