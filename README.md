[![progress-banner](https://backend.codecrafters.io/progress/redis/c259afa9-4a70-496c-9dda-4f0b2b3de03f)](https://app.codecrafters.io/users/minchurl?r=2qF)

This is a starting point for Rust solutions to the
["Build Your Own Redis" Challenge](https://codecrafters.io/challenges/redis).

In this challenge, you'll build a toy Redis clone that's capable of handling
basic commands like `PING`, `SET` and `GET`. Along the way we'll learn about
event loops, the Redis protocol and more.

**Note**: If you're viewing this repo on GitHub, head over to
[codecrafters.io](https://codecrafters.io) to try the challenge.

# Passing the first stage

The entry point for your Redis implementation is in `src/main.rs`. Study and
uncomment the relevant code, and push your changes to pass the first stage:

```sh
git commit -am "pass 1st stage" # any msg
git push origin master
```

That's all!

# Stage 2 & beyond

Note: This section is for stages 2 and beyond.

1. Ensure you have `cargo (1.88)` installed locally
1. Run `./your_program.sh` to run your Redis server, which is implemented in
   `src/main.rs`. This command compiles your Rust project, so it might be slow
   the first time you run it. Subsequent runs will be fast.
1. Commit your changes and run `git push origin master` to submit your solution
   to CodeCrafters. Test output will be streamed to your terminal.

# Architecture & Delegation

This project is a toy Redis implementation. All runtime code lives under `src/`.

## High-level flow

1. `src/main.rs`
   - Parses CLI args and replication role.
   - Builds global `AppContext`.
   - Starts expiration worker.
   - Accepts TCP connections and creates per-connection `ConnectionContext`.
2. `src/net/connection.rs`
   - Reads socket bytes.
   - Parses RESP frames.
   - Converts RESP to `ParsedCommand`.
   - Delegates execution to `CommandExecutor`.
   - Writes RESP response back to client.
3. `src/command/parse/mod.rs`
   - Parse layer only: `RespValue -> ParsedCommand`.
4. `src/command/router.rs`
   - Orchestrator layer only.
   - Delegates by command family:
     - `src/command/data/executor.rs`
     - `src/command/txn/executor.rs`
     - `src/command/replication/executor.rs`

## Context boundaries

- `src/server/context.rs`
  - `AppContext` (global/shared):
    - `db: MemoryStore`
    - `replication: ReplicationManager`
  - `ConnectionContext` (per-connection):
    - transaction state/queue

This split avoids mixing global server state with connection-local state.

## Module ownership

- `src/command/data/command.rs`
  - Data command definitions only (`DataCommand`, `SetTtlAction`).
- `src/command/data/executor.rs`
  - Data command execution logic and RESP mapping.
- `src/command/txn/command.rs`
  - Transaction command definitions only.
- `src/command/txn/executor.rs`
  - MULTI/EXEC/DISCARD behavior.
- `src/command/replication/command.rs`
  - Replication command definitions only (`REPLCONF`, `PSYNC`).
- `src/command/replication/executor.rs`
  - Replication command behavior and connection-level replication actions.
- `src/command/router.rs`
  - Command routing/orchestration across command families.
- `src/command/parse/mod.rs`
  - RESP-to-command parser entrypoint.
- `src/replication/manager.rs`
  - Replication role/state owner and replication INFO rendering.
- `src/protocol/resp/*`
  - RESP protocol model/parser/encoder.
- `src/storage/*`
  - In-memory data engine and data structures (kv/list/stream/ttl).

## Design rule used in this repo

- `*/command.rs`: enum/type definitions (no execution behavior).
- `*/executor.rs`: execution behavior.
- Parse (`src/command/parse/mod.rs`) and execute (`src/command/router.rs`) are explicitly separated.
