# dleam-front

`front` is the connection proxy that sits in front of [Dleam](https://dleam.io)'s PostgreSQL 19 core. It runs on BEAM.

Every client connection goes through it:

- PostgreSQL over TCP, with TLS and SCRAM authentication
- a Neon-compatible HTTP `/sql` endpoint
- WebSocket (`/v2`)

What it does on BEAM:

- one lightweight process per request, with a 128 MB `max_heap_size` cap, so a runaway request is killed without touching other databases
- transaction-level connection pooling in front of the core
- per-database concurrency limits (2 DML, 1 DDL)
- metering, waking sleeping databases, and routing between clusters

Why the proxy lives on BEAM, and what we rejected: [Architecture Design](https://dleam.io/design).

## Status of this snapshot

This is a snapshot of our Gleam rewrite branch, taken on 2026-12-11.

- `front` started as a mix of Gleam and Erlang. In this branch, 14 modules that were Erlang have been rewritten in Gleam, keeping the same module names and exported functions.
- Where a module exports the same function name with different arities, which Gleam cannot express, a thin Erlang facade keeps the original exports and delegates to `<module>_core.gleam`.
- The edges that touch `ets`, sockets, TLS and selective `receive` stay as small Erlang FFI files (`<module>_ffi.erl`).
- Production still runs the previous version until this branch passes all of our checks.

Lines in `src/` at this snapshot: 29,554 lines of Gleam, 8,291 lines of Erlang.

## Notes

- This repository is for reading. It does not run on its own: `front` needs the Dleam core and internal databases, and some tests refer to infrastructure that is not included here.
- Code comments and the original `README.ja.md` are in Japanese.
- Benchmarks of the whole stack, with scripts and raw data: [canon-ical/dleam-bench](https://github.com/canon-ical/dleam-bench).

## License and contributions

No license is granted (all rights reserved). The code is published so you can read it.

Issues are welcome. Pull requests are not accepted.
