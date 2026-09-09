# Pi

Pi support is early access. Install and configure Pi on the machine running the
environment. In the web or desktop app, open **Settings > Providers**, add a Pi
instance, and set **Binary path** if `pi` is not on that machine's `PATH`. Use
**Launch arguments** for ordinary Pi CLI options. T3 Code adds `--mode rpc` and
keeps Pi's configured home, environment, credentials, models, extension loading,
and saved project-trust policy. It never adds `--approve`.

Refresh provider status after changing Pi credentials or model configuration.
Discovered models appear in the web, desktop, and mobile model pickers. Provider
instances can currently be added or edited only from web or desktop.

Each T3 thread owns a Pi RPC process and records Pi's native session identity.
Reopening the thread resumes that native session. Cancelling a turn clears Pi's
queued prompts, cancels any pending dialog, and aborts the active run.

T3 Code renders streaming assistant text and readable tool activity. Pi extension
dialogs using `select`, `confirm`, `input`, or `editor` appear as T3 questions.
The common `question` and `questionnaire` tools are adapted to those dialogs.
Custom TUI components, HTML proxies, widgets, and other terminal-only rendering
are not supported. Attachments and Pi-backed commit, branch, pull request, and
thread-title generation are also not supported yet.

Pi continues to enforce its own permission and extension configuration. The T3
permission-mode selector does not loosen that configuration.
