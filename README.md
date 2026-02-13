[![progress-banner](https://backend.codecrafters.io/progress/redis/c259afa9-4a70-496c-9dda-4f0b2b3de03f)](https://app.codecrafters.io/users/minchurl?r=2qF)

# codecrafters-redis-rust

Toy Redis implementation in Rust for the CodeCrafters Redis challenge.

## Run

```sh
./your_program.sh
```

## High-Level Delegation

This codebase follows a strict separation between parsing, orchestration, and execution.

- `main`
  - bootstraps server process and shared application context
- `net`
  - handles TCP connection lifecycle and request/response I/O
- `protocol`
  - defines RESP model and parsing/encoding
- `command`
  - parses incoming RESP into typed commands
  - routes commands to the correct executor
  - executes command families (`data`, `txn`, `replication`)
- `replication`
  - owns replication role/state and replication-specific behavior
- `storage`
  - owns in-memory data structures and persistence-related logic

## Design Rules

- Command definitions and execution are separated.
- Parse layer and execute layer are separated.
- Global server state and connection-local state are separated.
