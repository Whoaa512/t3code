/**
 * How a pi tool call is presented as a T3 tool activity. Shared by the live
 * adapter and the session importer so imported history renders identically.
 */
export type PiToolItemType =
	| "command_execution"
	| "file_change"
	| "dynamic_tool_call"
	| "collab_agent_tool_call";

export const PI_SUBAGENT_TOOL = "subagent";
export const PI_MAX_TOOL_OUTPUT_CHARS = 4000;
const MAX_TOOL_INPUT_SUMMARY_CHARS = 200;

export function piToolItemType(name: string): PiToolItemType {
	if (name === "bash") return "command_execution";
	if (name === "write" || name === "edit") return "file_change";
	if (name === PI_SUBAGENT_TOOL) return "collab_agent_tool_call";
	return "dynamic_tool_call";
}

export function piTitleForTool(name: string): string {
	if (name === "bash") return "Command run";
	if (name === "write" || name === "edit") return "File change";
	if (name === "read") return "Read file";
	if (name === PI_SUBAGENT_TOOL) return "Subagent task";
	return name;
}

export function piTruncate(text: string, max: number): string {
	return text.length > max ? `${text.slice(0, max)}…` : text;
}

function nonEmptyString(value: unknown): string | undefined {
	return typeof value === "string" ? value.trim() || undefined : undefined;
}

export function piToolInputSummary(
	name: string,
	args: Record<string, unknown>,
): string | undefined {
	if (name === "bash") return nonEmptyString(args.command);
	if (name === "read" || name === "write" || name === "edit") return nonEmptyString(args.path);
	if (Object.keys(args).length === 0) return undefined;
	return piTruncate(JSON.stringify(args), MAX_TOOL_INPUT_SUMMARY_CHARS);
}

export function piToolData(toolName: string, args: Record<string, unknown>) {
	return { toolName, item: { input: args } };
}
