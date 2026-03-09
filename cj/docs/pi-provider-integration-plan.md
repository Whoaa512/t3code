# Pi Provider Integration Plan

## Goal

Optimize for **fastest MVP** while avoiding obvious architectural debt.

Constraints from interview:
- Phase 1 must include **chat + tool execution + model selection**
- **Session resume is required in Phase 1**
- **Approval flow deferred** from MVP
- Prefer a **lean Pi adapter/client**, not a full Codex manager clone up front

## Summary

Add Pi as a second provider in T3 Code alongside Codex. Pi runs as a subprocess via `pi --mode rpc`. Ship the thinnest provider integration that supports:
- creating Pi-backed threads
- sending prompts
- streaming assistant + tool events
- selecting models
- resuming Pi sessions in Phase 1

Do **not** start by cloning `CodexAppServerManager`. Build a small Pi-specific process client inside the Pi adapter path. Extract shared subprocess abstractions later only if duplication becomes real.

## Design Principles

1. **Fast MVP first**
2. **Keep provider-specific transport small**
3. **Match T3 canonical runtime events cleanly**
4. **Do not fake semantics**
   - file reads are not file changes
5. **Persist resume data from day one**
6. **Defer approvals until core loop is solid**

## Phase 1: MVP

**Goal:** Users can create Pi-backed threads, pick a Pi model, send messages, see streaming responses and tool activity, and resume sessions.

### 1. Contracts and shared model data

Update provider-wide types first.

#### `packages/contracts`
- Add `"pi"` to `ProviderKind`
- Add `PiProviderStartOptions` to `ProviderStartOptions`
  - `binaryPath?: string`
- Add Pi-specific `ProviderModelOptions` only if Pi needs structured options now
  - If not required for MVP, keep Pi model config as plain `model` string

#### `packages/contracts/src/model.ts`
Update all `Record<ProviderKind, ...>` maps:
- `MODEL_OPTIONS_BY_PROVIDER`
- `DEFAULT_MODEL_BY_PROVIDER`
- `MODEL_SLUG_ALIASES_BY_PROVIDER`
- `REASONING_EFFORT_OPTIONS_BY_PROVIDER`
- `DEFAULT_REASONING_EFFORT_BY_PROVIDER`

#### `packages/shared/src/model.ts`
Update helpers that assume Codex-only defaults.

### 2. Server: lean Pi process client

New file:
- `apps/server/src/provider/pi/PiProcessClient.ts`

Purpose:
- small helper for Pi subprocess lifecycle
- not a generic manager abstraction yet

Responsibilities:
- spawn `pi --mode rpc`
- optionally pass resume/session args
- write JSON-RPC-ish commands to stdin
- parse stdout events line-by-line
- surface stderr for logs/diagnostics
- handle process exit/error

Suggested context:

```ts
interface PiSessionContext {
  session: ProviderSession;
  child: ChildProcessWithoutNullStreams;
  output: readline.Interface;
  activeTurnId?: TurnId;
  isStreaming: boolean;
  sessionPath?: string;
  resumeCursor?: unknown;
}
```

### 3. Server: Pi adapter

New files:
- `apps/server/src/provider/Services/PiAdapter.ts`
- `apps/server/src/provider/Layers/PiAdapter.ts`

Implement `ProviderAdapterShape<ProviderAdapterError>`.

Methods:
- `startSession`
- `sendTurn`
- `interruptTurn`
- `respondToRequest` → return unsupported/deferred error for MVP
- `respondToUserInput` → return unsupported/deferred error for MVP
- `stopSession`
- `listSessions`
- `hasSession`
- `readThread`
- `rollbackThread` → unsupported
- `stopAll`
- `streamEvents`

Capabilities:

```ts
{
  sessionModelSwitch: "in-session"
}
```

If Pi model switching is not stable enough, downgrade to `"restart-session"` and document it.

### 4. Session start + resume

Resume is Phase 1, so plan for it immediately.

Use existing session persistence hooks:
- `ProviderSessionDirectory`
- `resumeCursor`
- `runtimePayload`

Persist at least:
- Pi provider kind
- session/runtime status
- Pi session file path or Pi-native resume token
- last known model
- any Pi resume cursor needed to restore thread continuity

#### Start behavior
- new thread: spawn Pi in new-session mode
- resumed thread: spawn Pi with prior session path/token
- after boot, verify readiness with a lightweight state/readiness command
- if model is specified, set it during session startup

### 5. Send turn behavior

Keep adapter API simple.

T3 calls `sendTurn` once. The Pi adapter decides whether to issue:
- prompt
- follow-up/continue style command
- resumed turn command

Do **not** make T3 semantics depend on `isStreaming` transport state.

### 6. Event translation

Translate Pi events into canonical `ProviderRuntimeEvent`s.

Use conservative mappings.

#### Core mappings

```text
Pi event                     -> T3 runtime event
---------------------------------------------------------------
agent_start                  -> session.state.changed { state: "running" }
agent_end                    -> session.state.changed { state: "ready" }
turn_start                   -> turn.started
turn_end                     -> turn.completed
message_start                -> item.started { itemType: "assistant_message" }
message_update text          -> content.delta { streamKind: "assistant_text" }
message_update thinking      -> content.delta { streamKind: "reasoning_text" }
message_end                  -> item.completed { itemType: "assistant_message" }
tool_execution_start bash    -> item.started { itemType: "command_execution" }
tool_execution_update bash   -> content.delta { streamKind: "command_output" }
tool_execution_end bash      -> item.completed { itemType: "command_execution" }
tool_execution_start edit    -> item.started { itemType: "file_change" }
tool_execution_update edit   -> content.delta { streamKind: "file_change_output"|"unknown" }
tool_execution_end edit      -> item.completed { itemType: "file_change" }
file read tool activity      -> item.started/completed { itemType: "unknown" } or omit item wrapper if no clean fit
extension_error              -> runtime.error
process exit                 -> session.exited
```

Notes:
- Do **not** map `read` to `file_change`
- Prefer `unknown` over incorrect canonical semantics
- If Pi provides usage/model info at turn end, attach it to `turn.completed`

### 7. Registry wiring

Update:
- `ProviderAdapterRegistryLive`
- any provider switch statements assuming Codex-only support

### 8. Web UI

Phase 1 includes provider + model selection.

#### Thread/chat UI
- add provider picker: `Codex | Pi`
- lock provider after thread starts if current UX expects immutable provider per thread
- model picker updates based on selected provider

#### Settings UI
- support default provider = Pi
- allow Pi custom model slugs if built-in list is incomplete

#### Conditional UI
- hide Codex-only controls when Pi is selected
- do not add Pi-only advanced controls yet

### 9. Tests

Move testing into MVP, not after UI.

#### Contract/shared tests
- provider kind expands cleanly
- model helpers support Pi

#### Adapter tests
- fake Pi stdout event stream -> expected `ProviderRuntimeEvent`s
- process exit/error handling
- resume startup path
- unsupported operations return expected errors

#### Provider service integration tests
- route Pi threads to Pi adapter
- stream Pi runtime events through provider service
- resume uses persisted Pi binding data

#### Web tests
- provider picker shows Pi
- model picker switches by provider

## Phase 2: Approval flow

**Goal:** Add approval/user-input flow after MVP is stable.

Preferred order:
1. check whether Pi has a native approval/request mechanism
2. if yes, map it directly
3. if not, add a Pi extension bridge

Do not assume extension-first until native support is ruled out.

Possible implementation:
- bundled `t3-approval-bridge.ts`
- map Pi extension UI requests to `request.opened`
- wire `respondToRequest` / `respondToUserInput`

## Phase 3: Pi-specific UX

After core provider support is stable:
- steering/follow-up controls
- manual compaction
- richer session resume UX
- better model hot-switch UX
- Pi-specific status indicators

## Implementation Order

1. Expand contracts/shared for `pi`
2. Add Pi model/default plumbing
3. Build `PiProcessClient`
4. Build `PiAdapter`
5. Wire provider registry + provider service paths
6. Add adapter/integration tests
7. Add web provider/model picker support
8. Add Phase 1 resume persistence polish
9. Ship MVP
10. Later: approvals
11. Later: Pi-native UX

## Assumptions

- Pi binary available as `pi` by default
- configurable via `providerOptions.pi.binaryPath`
- Pi supports subprocess RPC mode via `pi --mode rpc`
- Pi exposes enough session data to support Phase 1 resume
- no approval flow in MVP
- each Pi thread owns one Pi subprocess

## Non-goals for MVP

- approval bridge
- rollback/fork support
- advanced Pi-only UI controls
- generic cross-provider subprocess abstraction

## Risks

### 1. Pi resume semantics may be weaker than expected
If true, still persist all resume metadata in Phase 1 and degrade gracefully.

### 2. Event model mismatch
Pi tool/read events may not fit T3 canon exactly. Prefer `unknown` over incorrect mapping.

### 3. Memory usage
One Pi process per thread may be expensive. Accept for MVP. Revisit only if usage proves problematic.

## Why this plan is more optimal

Compared with a Codex-manager clone approach, this plan is better because it:
- ships the MVP faster
- avoids premature shared abstraction
- includes resume in Phase 1 as required
- keeps event mapping honest
- defers approval complexity until the core loop works
