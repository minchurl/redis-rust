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
  - owns replication state and policy (role, replid, offsets, replica metadata)
  - decides semantic replication outcomes (`what` to do)
  - does not perform socket I/O
- `ReplicaSession` (replica side)
  - owns one TCP connection to master
  - executes handshake and stream protocol (`how` to do it)
- `ActionHandler` (master connection side)
  - executes replication side effects for a connection (for example RDB transfer)
  - transport/protocol execution only, no global replication policy

Direction rule:
- manager decides `what`
- sessions/handlers execute `how`

Future direction (master mode):
- master keeps a managed collection of replica sessions
- manager coordinates lifecycle, offsets, fanout routing
- each replica session task handles its own connection I/O

## Design Rules

- Command definitions and execution are separated.
- Parse layer and execute layer are separated.
- Global server state and connection-local state are separated.
