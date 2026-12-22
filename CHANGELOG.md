# Changelog

All notable changes to the LSP Bridge project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- Server-to-client requests are now answered instead of dropped. JSON-RPC requires a response to every request, and servers such as taplo block all further work until their `workspace/configuration` request is answered — previously such requests were parsed, logged, and then silently discarded, deadlocking the server (e.g. `documentSymbol` hung indefinitely). Now: `workspace/configuration` is answered with one value per requested item (items are resolved by their `section` and `scopeUri`, so scopes that need different values get their own; an item that names no `section` — or an empty one, a spelling some servers use interchangeably with omission — is answered with the whole configuration), `window/showMessageRequest` is accepted with no action selected when its params are well-formed (absent or unparsable params are answered with `InvalidParams` -32602 instead of looking accepted), acknowledgement-only requests (`window/workDoneProgress/create` and the refresh family such as `workspace/semanticTokens/refresh`) are answered with `null` instead of an error, and unknown methods get `MethodNotFound` (-32601).
- `client/registerCapability` and `client/unregisterCapability` are now rejected with `MethodNotFound` (-32601) instead of acknowledged. The bridge does not act on dynamically registered client capabilities; acknowledging them told the server a capability (e.g. watched-file notifications) was active while the bridge could not deliver the corresponding events, so the client silently missed events the server relied on.
- Dropping an `LspProcess` whose server is still running no longer hangs: the drop killed the process by blocking on `Child::kill`, which waits for the exit status and therefore deadlocks whenever a runtime is not actively driving its scheduler (e.g. while unwinding from a panic, or from async context). It now sends the kill signal synchronously, like tokio's own `kill_on_drop`, and hands the child to a reaper thread so the exit status is still collected: previously the killed child could linger as a zombie (consuming a process-table entry per drop) whenever no runtime was left to drive tokio's orphan queue. The kill result is no longer discarded: if the signal cannot be sent, the failure is logged and the reaper bounds its wait instead of polling forever for an exit that may never come, and `Drop` reads the process state directly rather than through `is_running`, so a process whose state cannot be read is killed as well instead of being left running. If the OS refuses the reaper thread, the failure is logged and the child is reaped inline instead — the hand-off has no fallible send step that could strand the child (the killed child waits in a shared slot the reaper thread draws from, which a refused spawn leaves intact), and the inline reap never blocks an executor thread: while a runtime is in sight the handle is simply dropped for tokio's orphan queue to collect, because blocking that thread for seconds under the very exhaustion that broke the spawn would stall every other task; only with no runtime left does a bounded synchronous wait run, so the child still cannot linger as a zombie when no runtime is left.

### Added

- `LspServer::with_workspace_configuration(section, value)` and `LspServer::with_workspace_configuration_for_scope(section, scope_uri, value)` provide the values returned when a server asks for configuration via `workspace/configuration`; sections without a configured value are answered with `null`, and a scoped value wins for its scope while other scopes fall back to the section's unscoped value. Providing values also advertises the `workspace.configuration` client capability, so servers that only issue `workspace/configuration` requests when the client advertises support actually ask for them. Values that cannot be serialized are reported as errors instead of being silently dropped. (`LspProcess::with_workspace_configuration` exposes the same at the process level.) The configuration is provided by `LspServer` rather than as a new `LspServerConfig` field, so existing struct literals and saved (deserialized) configs keep working. Note: some servers (taplo) only apply configuration to documents inside the workspace folders passed at `initialize` — set `root_path`/`workspace_folder` accordingly.
- `LspServer::with_notification_channel(sender)` forwards every notification the server sends to a bounded `mpsc::Sender<LspNotification>` (`LspProcess::with_notification_channel` exposes the same at the process level), so applications can handle server notifications themselves — including the ones the bridge only logs (diagnostics, window messages). This unblocks servers that wait on a notification round-trip instead of a request response: Volar-based servers such as `@vue/language-server` 3.x proxy tsserver commands as `tsserver/request` notifications and block all further work until a `tsserver/response` notification comes back; the application answers them via `LspServer::notify`. The channel is bounded — when the queue is full, notifications are dropped instead of growing without limit, and the reader task is never blocked on it (that would stall every other message, including answers servers wait for). Drop warnings are rate-limited (the first drop and every hundredth thereafter, with the running total) so a chatty server against a stalled application cannot turn drops into unbounded log volume, and a channel whose receiver is gone is stopped after one attempt instead of being retried — and logged — for every later notification. The channel is provided by `LspServer` rather than as an `LspServerConfig` field, so existing struct literals and saved (deserialized) configs keep working.

## [0.4.7] - 2026-12-20 (allocated by pm-assist; additive behaviour change, not breaking)

- Stopping a ready server (`stop_server`, and when the bridge is dropped or shut down) sends it `shutdown` and `exit` before ending its process. A server that does not answer is ended after a short bounded wait.

## [0.4.6] - 2026-12-17 (allocated by pm-assist; CI only; not breaking)

- CI: the `deny` job's cargo-deny action is repinned to the composite action's fixed defaults (`--all-features`, the Docker action's argument order).

## [0.4.5] - 2026-12-17

- CI: the `deny` job runs cargo-deny from the checksummed release binary of CodeRipper's composite action (no Docker Hub pull).

## [0.4.4] - 2026-12-14

### Security

- `serde_json` minimum raised to 1.0.157 (RUSTSEC-2026-0649, -0650, -0659). `Cargo.lock` updated to current versions, which also clears RUSTSEC-2026-0486 (`rustix`) and the yanked `serde` and `pin-project-lite` releases.

### Fixed

- `open_document` sent language id `plaintext` for `.tsx`, `.jsx`, `.mts`, `.cts`, `.mjs` and `.cjs` files. They are now `typescriptreact`, `javascriptreact`, `typescript` (`.mts`, `.cts`) and `javascript` (`.mjs`, `.cjs`).

## [0.4.3]

### Security

- Dependencies: `url` 2.5.8 to 2.5.9 and `form_urlencoded` 1.2.2 to 1.2.3 in `Cargo.lock` (RUSTSEC-2026-0592: `Url::origin()` stack overflow on nested `blob:` URLs). Lockfile only; no source change.

## [0.4.2]

### Changed

- CI only: workflow actions are pinned to full commit SHAs (tag kept in a trailing comment); `dtolnay/rust-toolchain` steps pass an explicit `toolchain` input because a SHA no longer carries the branch name; workflows default to `contents: read`.
- Added `.github/CODEOWNERS` (`* @ciresnave`).

## [0.4.1]

### Added

- `deny.toml` and a `deny` CI job (cargo-deny: advisories, licences, bans, sources).

## [0.4.0]

### Fixed

- `rootUri` and `workspaceFolders[].uri` in `initialize` were `"file://" + path.display()`: on Windows that is `file://C:\dir` (not a URI), so rust-analyzer never loaded the workspace and go-to-definition returned null. `utils::uri::from_path` now builds a percent-encoded `file:///C:/dir` URL via `Url::from_file_path` (relative paths are made absolute first) and `initialize` uses it.

### Added

- `LspError::ContentModified` (server error -32801). It is recoverable (`is_recoverable()`), so callers retry instead of treating a stale result as a failure.

### Changed

- **Breaking:** the new `LspError` variant makes exhaustive matches on `LspError` non-exhaustive; pre-1.0, so the minor moves: 0.4.0.

## [0.3.0]

### Added

- `LspClient::get_declaration` and `LspBridge::get_declaration` (`textDocument/declaration`). Thanks to Olaf Leidinger (#2).

### Changed

- **Breaking:** `LspBridge::find_references` takes an `include_declaration: bool` and forwards it to the client (it was hard-coded to `false`; `docs/PRODUCTION_GUIDE.md` already showed the four-argument call).

## [0.2.1]

### Changed

- Minimum supported Rust version is now declared: `rust-version = "1.89"` (edition 2024; `uuid` needs 1.89).
- Dev/runtime dependencies updated: `rand` 0.10, `criterion` 0.8 (dev); lockfile refreshed.
- CI gains an MSRV job (1.89).

### Fixed

- README quick-start pinned `lsp-bridge = "0.1"`; it now says `"0.2"`.
- README CI badge and clone URL pointed at `your-username/lsp-bridge`; they now point at `ciresnave/lsp-bridge`.

### Added

- Complete implementation of LSP 3.17 specification
- Server lifecycle management (startup, shutdown, crash recovery)
- Asynchronous communication with tokio runtime
- Document synchronization and state management
- Comprehensive error handling with detailed context
- Support for multiple LSP servers running simultaneously
- Automatic server capability detection and negotiation
- Performance monitoring and profiling capabilities
- Memory usage tracking and optimization
- Resource limiting and hardening features
- Comprehensive testing framework with real LSP integration
- Thread-safe concurrent operations with DashMap
- Structured logging with tracing integration
- Builder pattern configuration with validation
- Request/response correlation and timeout handling
- Process management with proper cleanup
- Circuit breaker pattern for robustness
- Rate limiting and backpressure handling

### Core Features Implemented

- **Bridge Management**: Multi-server coordination and routing
- **Document Operations**: Open, close, update, and synchronization
- **LSP Features**:
  - Code completion with filtering and ranking
  - Hover information with rich content
  - Go-to-definition with link support
  - Document formatting and range formatting
  - Diagnostics publishing and clearing
  - Find references with context
  - Rename operations with validation
  - Code actions and quick fixes
  - Workspace symbols search
- **Configuration**: Flexible server configuration with validation
- **Monitoring**: Health checks, metrics collection, and observability
- **Security**: Input validation, resource limits, and safe defaults

### Testing & Quality

- Unit tests for all public APIs (34 passing tests)
- Integration tests with real LSP servers
- Performance benchmarks and profiling
- Memory leak detection and validation
- Error condition testing and recovery
- Concurrent access testing
- Property-based testing for protocol compliance

### Documentation

- Comprehensive API documentation with examples
- Architecture documentation with diagrams
- Contributing guidelines for new developers
- Real-world usage examples and tutorials
- Performance optimization guide
- Troubleshooting and debugging guide

### Development Tools

- Automated CI/CD pipeline setup
- Code formatting and linting with clippy
- Performance regression detection
- Memory usage monitoring
- Security vulnerability scanning
- Dependency license compliance checking

## Versioning Guidelines

This project follows [Semantic Versioning](https://semver.org/):

- **MAJOR** (x.0.0): Breaking API changes
- **MINOR** (0.x.0): New features, backward compatible
- **PATCH** (0.0.x): Bug fixes, backward compatible

### Pre-1.0.0 Versioning

During the 0.x.x phase:

- **MINOR** versions (0.x.0) may include breaking changes
- **PATCH** versions (0.0.x) are for bug fixes and small improvements
- Breaking changes will be clearly documented in the changelog

### API Stability Promise

Starting with version 1.0.0:

- Public APIs will follow strict semantic versioning
- Breaking changes will only occur in major versions
- Deprecation warnings will be provided for at least one minor version
- Migration guides will be provided for major version upgrades

### Release Schedule

- **Patch releases**: As needed for critical bug fixes
- **Minor releases**: Monthly for new features and improvements  
- **Major releases**: As needed for significant architectural changes

### Supported Rust Versions

- **Minimum Supported Rust Version (MSRV)**: 1.64.0
- MSRV changes are considered breaking changes
- Support for the latest stable Rust version is guaranteed
- Support for the previous 6 stable releases is maintained when possible

### Fixed

- None (initial release)

### Security

- Input validation for all messages received from LSP servers
- Rate limiting for request frequencies
- Resource limiting to prevent excessive memory usage
- Circuit breakers to handle misbehaving servers

## [0.1.0] - TBD

Initial release

# Versioning Guidelines

LSP Bridge follows [Semantic Versioning](https://semver.org/):

- **MAJOR** version for incompatible API changes
- **MINOR** version for new functionality in a backwards compatible manner
- **PATCH** version for backwards compatible bug fixes

## Version Numbering

- **0.x.y**: Alpha/Beta releases (API may change without warning)
- **1.x.y**: Stable releases (API stable except for major version bumps)

## API Stability Guarantees

Once LSP Bridge reaches 1.0.0, the following stability guarantees apply:

1. **Public API**: All public functions, structs, and traits in non-experimental modules
   are considered stable and will only have breaking changes in major releases.

2. **Feature Flags**: Enabling different feature flags may change behavior but not in
   a breaking way for existing code.

3. **Dependencies**: Major version changes to public dependencies may trigger a major
   version change in LSP Bridge.

## Experimental Features

Some features may be marked as experimental using:

- Documentation comments stating "**EXPERIMENTAL**"
- Modules prefixed with `experimental_`
- Features flags prefixed with `experimental-`

Experimental features do not have the same stability guarantees.

## Release Process

1. Update version in Cargo.toml
2. Update CHANGELOG.md with release notes
3. Create a git tag with the version number
4. Publish to crates.io
5. Create a GitHub release

## Deprecation Policy

1. Features are marked as deprecated at least one minor release before removal
2. Deprecation warnings provide migration paths where possible
3. Deprecated features will only be removed in major releases
