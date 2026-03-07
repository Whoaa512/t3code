# Pi Provider Integration Plan

## Summary

Add Pi as a second provider in T3 Code, alongside Codex. Pi runs as a subprocess (`pi --mode rpc`) matching the existing Codex integration pattern. Phased delivery: MVP first (streaming, tools, model selection), then approval bridging, then Pi-specific features.

## Phases

### Phase 1: MVP — Streaming Sessions
**Goal:** Users can create Pi-backed threads, send messages, and see streaming responses with tool execution.

#### contracts package
- Add `"pi"` to `ProviderKind` union (`Schema.Literal("codex")` → `Schema.Literals(["codex", "pi"])`)
- Add `PiProviderStartOptions` to `ProviderStartOptions` (binaryPath field)

#### server: PiRpcManager
New file: `apps/server/src/piRpcManager.ts`
- Mirrors `CodexAppServerManager` structure
- Manages child processes: `Map<ThreadId, PiSessionContext>`
- Spawns: `pi --mode rpc --no-session` (or `--session <path>` for resume)
- stdin: send JSON commands (`prompt`, `abort`, `set_model`, `set_thinking_level`, `get_state`, `get_available_models`)
- stdout: parse JSON events line-by-line
- stderr: capture, filter, log (same pattern as Codex)
- Process lifecycle: handle `exit`, `error` events → emit session state changes

**PiSessionContext:**
```typescript
interface PiSessionContext {
  session: ProviderSession;
  child: ChildProcessWithoutNullStreams;
  output: readline.Interface;
  isStreaming: boolean;
  pendingExtensionUiRequests: Map<string, PendingExtensionUiRequest>;
}
```

**Key behaviors:**
- `startSession`: spawn Pi, send `get_state` to confirm ready, send `set_model` if model specified
- `sendTurn`: if `isStreaming`, send with `streamingBehavior: "followUp"`. Otherwise send `prompt`.
- `interruptTurn`: send `abort`
- `stopSession`: kill child process tree

#### server: PiAdapter
New files:
- `apps/server/src/provider/Services/PiAdapter.ts` (service tag)
- `apps/server/src/provider/Layers/PiAdapter.ts` (implementation)

Implements `ProviderAdapterShape<ProviderAdapterError>`:

| Method | Implementation |
|---|---|
| `startSession` | Spawn Pi process, configure model/thinking |
| `sendTurn` | `prompt` command to stdin |
| `interruptTurn` | `abort` command |
| `respondToRequest` | Stub (Phase 2) |
| `respondToUserInput` | Stub (Phase 2) |
| `stopSession` | Kill process |
| `listSessions` | Return from in-memory map |
| `hasSession` | Check in-memory map |
| `readThread` | `get_messages` → translate to ProviderThreadSnapshot |
| `rollbackThread` | Return error ("not supported") |
| `stopAll` | Kill all Pi processes |
| `streamEvents` | Event translation stream |

**capabilities:**
```typescript
{
  sessionModelSwitch: "in-session" // Pi supports set_model during session
}
```

#### Event Translation: Pi → T3 ProviderRuntimeEvent

```
Pi Event                          → T3 ProviderRuntimeEvent
─────────────────────────────────────────────────────────
agent_start                       → session.state.changed { state: "running" }
agent_end                         → session.state.changed { state: "ready" }
turn_start                        → turn.started {}
turn_end                          → turn.completed { state, usage }
message_start                     → item.started { itemType: "assistant_message" }
message_update (text_delta)       → content.delta { streamKind: "assistant_text", delta }
message_update (thinking_delta)   → content.delta { streamKind: "reasoning_text", delta }
message_update (toolcall_start)   → item.started { itemType: "command_execution"|"file_change" }
message_update (toolcall_end)     → (no-op, wait for tool_execution_end)
message_end                       → item.completed { itemType: "assistant_message" }
tool_execution_start              → item.started { itemType: mapped from toolName }
tool_execution_update             → content.delta { streamKind: "command_output", delta }
tool_execution_end                → item.completed { itemType, status }
auto_compaction_start             → runtime.warning { message: "Compacting context..." }
auto_compaction_end               → runtime.warning { message: "Context compacted" }
auto_retry_start                  → runtime.warning { message: "Retrying..." }
auto_retry_end                    → (no event if success, runtime.error if failure)
extension_error                   → runtime.error { message }
```

**Tool name → CanonicalItemType mapping:**
- `bash` → `command_execution`
- `read` → `file_change` (file_read doesn't exist as canonical, use file_change)
- `edit`, `write` → `file_change`
- others → `unknown`

#### server: Registry wiring
- Update `ProviderAdapterRegistryLive` to include `PiAdapter`
- Both adapters registered, selected by `ProviderKind`

#### server: WebSocket API
- Add Pi-specific methods if needed (initially none — Pi works through existing provider API)
- Model list: when provider is `"pi"`, use `get_available_models` RPC → return to web

#### web: Provider Selection UI
- Thread creation: add provider picker (dropdown: Codex / Pi)
- Settings: global default provider
- Model picker: dynamically populated based on selected provider
- Thinking level: show selector when Pi is selected (Pi supports off/minimal/low/medium/high/xhigh)

#### web: Conditional UI
- Hide Codex-specific UI when provider is Pi (e.g., Codex plan mode, spark model)
- Show Pi status indicators (compaction happening, retry in progress)

### Phase 2: Approval Bridging
**Goal:** Users can approve/decline tool executions for Pi sessions.

#### Pi Extension: t3-approval-bridge.ts
Ships as a bundled asset in T3 server. Passed to Pi via CLI: `pi --mode rpc --extension /path/to/t3-approval-bridge.ts`

```typescript
// Pseudocode
export default function (pi: ExtensionAPI) {
  pi.on("tool_call", async (event, ctx) => {
    const toolName = event.toolCall.name;
    const args = event.toolCall.arguments;
    
    // Ask T3 for approval via extension UI protocol
    const decision = await ctx.ui.select(
      `Allow ${toolName}?`,
      ["Allow", "Allow for session", "Decline"],
      { timeout: 0 } // no timeout, wait for user
    );
    
    if (decision === "Decline") {
      return { abort: true };
    }
    // Allow (or Allow for session — track in extension state)
  });
}
```

#### PiRpcManager: Extension UI handling
- When Pi emits `extension_ui_request`, map to `request.opened` ProviderRuntimeEvent
- Store pending request in `pendingExtensionUiRequests`
- When T3 calls `respondToRequest`, send `extension_ui_response` to Pi's stdin

#### web: Approval UI
- Already exists for Codex. Wire it to work with Pi's request events.
- Map Pi's extension_ui_request fields to T3's approval dialog format.

### Phase 3: Pi-Specific Features
**Goal:** Expose Pi's unique capabilities in T3's UI.

#### Steering & Follow-up Messages
- New WebSocket methods: `pi.steer`, `pi.followUp`
- Web UI: during streaming, show "Steer" and "Follow-up" buttons/input
- Maps to Pi's `steer` and `follow_up` RPC commands

#### Compaction Controls
- New WebSocket method: `pi.compact`
- Web UI: button to trigger manual compaction, status indicator during auto-compaction
- Maps to Pi's `compact` RPC command

#### Session Resume
- Map ThreadId → Pi session file path (stored in adapter + persisted)
- On `startSession` with `resumeCursor`, use `pi --mode rpc --session <path>`
- Pi loads previous session state

#### Model Hot-Switching
- Already supported via `set_model` RPC command
- Wire to T3's model picker — when user changes model mid-session, send `set_model`

## Implementation Order

1. `ProviderKind` union update (contracts)
2. `PiRpcManager` (core subprocess management)
3. `PiAdapter` layer (ProviderAdapterShape implementation)
4. Registry wiring
5. Web: provider picker + model selection
6. Integration testing
7. Phase 2: approval extension + bridging
8. Phase 3: steering, compaction, resume

## Assumptions & Defaults

- Pi binary found in PATH (`pi`). Configurable via `providerOptions.pi.binaryPath`.
- Pi runs in `--no-session` mode by default (ephemeral). Session persistence added in Phase 3.
- No approval flow in Phase 1 — Pi runs full-auto.
- Pi's thinking level defaults to `medium` unless user specifies.
- Each T3 thread gets its own Pi process (no process pooling).
- If `get_available_models` returns empty, show setup instructions to user.

## Dissenting Notes

- **Memory concern (minor):** Each Pi process ~100-200MB. With many threads, could be significant. Acceptable for desktop app. Monitor and document.
- **rollbackThread unsupported:** Pi doesn't have native rollback. Stubbed with error. Could use Pi's `/fork` API later but adds complexity.
- **Extension distribution:** The t3-approval-bridge extension needs to ship with T3's server. Adds a Pi-specific asset to manage. Acceptable complexity for the value it provides.
