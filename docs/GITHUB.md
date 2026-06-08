# GitHub setup

Suggested metadata when you create the repo (`codejupiter/cardinal`).

## Description (the one-liner under the repo name)

> Sharded time-series database: a C++ Gorilla/WAL storage engine and a Go
> control plane (consistent-hash sharding, quorum replication, tunable
> consistency), connected by a lock-free shared-memory ring. AVX2 aggregation.

## Topics

```
time-series-database  cpp  golang  gorilla-compression  consistent-hashing
replication  quorum  shared-memory  lock-free  simd  avx2  write-ahead-log
distributed-systems  storage-engine
```

## Push

```bash
git remote add origin git@github.com:codejupiter/cardinal.git
git branch -M main
git push -u origin main
```

## Before you publish

- The CI badge in the README 404s until the first Actions run completes — push,
  let CI go green, and it resolves on its own.
- The benchmark numbers in the README were measured in a single-core sandbox.
  Re-run `make bench` and `make bench-shm` on real hardware and update the two
  tables — the shared-memory and cache-resident SIMD numbers will look better
  with true parallelism and a real cache hierarchy.
- The commit history here is organized into logical, themed commits from the
  finished tree rather than a keystroke-by-keystroke log. It reads cleanly and
  HEAD builds green; if you want strictly bisectable history going forward,
  keep committing incrementally as you add the remaining roadmap phases.
