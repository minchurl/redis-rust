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
  - owns replication role/state and replication protocol/session behavior
- `storage`
  - owns in-memory data structures and persistence-related logic

## Replication Delegation

- `ReplicationManager`
  - owns global replication role/state (`MasterState` / `ReplicaState`)
  - exposes replication info and role-specific state transitions
  - does not perform socket I/O
- `replication/session`
  - `session::replica` owns one TCP connection to master and runs handshake protocol
  - `session::master` owns one master<->replica connection abstraction (read/write frames)
- `replication/worker`
  - `worker::replica_worker` keeps replica-side stream loop and applies incoming master commands
  - `worker::master_worker` runs one task per replica connection and accepts propagated payload input
  - `MasterWorkerRegistry` is the shared fanout handle for master mode
- `net/client_worker`
  - runs per-connection request loop
  - executes command results and replication side effects (for example sending empty RDB on PSYNC)
- `replication/rdb`
  - owns raw RDB bulk payload writing

Direction rule:
- manager decides `what`
- session/worker/net code executes `how`

Session model:
- `session::replica` is for outbound replica->master behavior.
- `session::master` is per-replica inbound master-side behavior.
- worker registries are shared handles (`AppContext`) and exist only for relevant role (`Option` for master mode).

Future direction (master mode):
- add master-side replica registry (connected replicas, offsets, liveness)
- keep one worker/task per connected replica
- fanout write commands to replica workers via channels

## Design Rules

- Command definitions and execution are separated.
- Parse layer and execute layer are separated.
- Global server state and connection-local state are separated.
