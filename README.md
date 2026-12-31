# kalanjiyam (களஞ்சியம்)

`kalanjiyam` is a distributed, ACID-compliant key-value store: S3 with transactions and
ordered scans, on disks that it manages itself. Build a row store, a column store, or an
object store on top. `Pezhai` (பேழை) is the storage engine on each node.

## Version 1

- **Cluster:** Shards split, merge, and move on their own. Nodes can be added, emptied,
  and removed.
- **Copies:** Raft keeps 1, 3, or 5, set per cluster. With 3 or 5, commits survive losing
  a node, or a zone that holds fewer than half of a shard's copies. Checksums find
  damaged data, and another copy repairs it.
- **Clients:** Thin Go and C++ libraries. Servers coordinate the transactions.
- **Protocol:** One public RPC protocol for clients and nodes. It is not gRPC.
- **Priority:** Small, fast transactions. Large values use separate connections, so they
  do not hold these up.
- **Threads:** Kalanjiyam owns every thread. No library may start one or run an event
  loop.
- **Not included:** SQL, S3 API, multi-region clusters, backup and restore, erasure
  coding, change feed, encryption, logins, scaling to zero, provisioning hardware.

## Develop

Install [Homebrew](https://brew.sh) on macOS or Linux, then run
`scripts/install_dev_tools.sh`.

| Command | What it does |
| --- | --- |
| `cmake --workflow default` | Build, test, and lint |
| `cmake --workflow address` | Test with the address sanitizer |
| `cmake --workflow thread` | Test with the thread sanitizer |
| `cmake --workflow model` | Run the proofs of the model |
| `cmake --build --preset format` | Format the code |

The code is C++26 with modules, and builds only with Clang 23 and its libc++. Use the
clangd from LLVM 23 in your editor.

## Layout

- [`model`](model/kalanjiyam.qnt): what the store promises, with proofs, and what it
  takes as true, in [Quint](https://quint.sh).
- [`api`](api/kalanjiyam_client.proto): a sketch of the API. The model overrides it.
- `scripts`: tools for development and CI.
- [`AGENTS.md`](AGENTS.md): the rules for code, names, and docs.
