# kalanjiyam (களஞ்சியம்)

`kalanjiyam` is a distributed, ACID-compliant key-value store.
`Pezhai` (பேழை) is its single-node storage engine.

Think of S3 with transactions and ordered scans, on disks that it manages itself.
Build a row store, a column store, or an object store on top.

The [model](model/store.qnt) defines what the store promises. The
[API](api/kalanjiyam_client.proto) is a sketch. Where they differ, the model is right.

## Version 1

- **Cluster:** Shards split, merge, and move on their own. Nodes can be added,
  emptied, and removed.
- **Copies:** Raft keeps 1, 3, or 5 copies, set per cluster. With 3 or 5, commits
  survive losing a node, or a zone that holds at most half of a shard's copies.
  Checksums find damaged data, which is repaired from another copy if there is one.
- **Clients:** Thin Go and C++ libraries. Servers coordinate the transactions.
- **Protocol:** One public RPC protocol for clients and nodes. It is not gRPC.
  Large values use separate connections.
- **Priority:** Small, fast transactions first. Large values must not hold them up.
- **Threads:** Kalanjiyam owns every thread. Libraries must not start threads or
  run an event loop.
- **Not included:** SQL, S3 API, multi-region clusters, backup and restore, erasure
  coding, change feed, encryption, logins, scaling to zero, provisioning hardware.

## Develop

Install [Homebrew](https://brew.sh) on macOS or Linux, then all the tools:

```sh
scripts/install_dev_tools.sh
```

| Command | What it does |
| --- | --- |
| `cmake --workflow default` | Build, test, and lint |
| `cmake --workflow address` | Test with the address sanitizer |
| `cmake --workflow thread` | Test with the thread sanitizer |
| `cmake --workflow model` | Check the model |
| `cmake --build --preset format` | Format the code |

The code is C++26 with modules, and builds only with Clang 23 and its libc++. Use
the clangd from LLVM 23 in your editor.

## Model

`model/` is written in [Quint](https://quint.sh). Try the store by hand:

```sh
scripts/quint.sh repl --require=model/store.qnt::store
```

```
init
commit({ conditions: Set(), needs: Set(), changes: Map(1 -> Put("a")) })
state
```

See the steps that lead to a violation:

```sh
scripts/quint.sh verify model/store_test.qnt --main=on_call_nothing \
  --init=start --invariant=safe --backend=tlc
```

To add a scenario, write a module with `start`, `step`, and `safe` in a `_test.qnt`
file, and list it in `model/CMakeLists.txt`. Add a second one without the
protection. It must fail, which proves that the check works.

## Layout

- `api`: the API sketch.
- `model`: the model and its scenarios.
- `scripts`: tools for development and CI.
- `.agents/skills`: rules for coding agents. `write-cpp` is the C++ guide.

## Contributing

Write in ASCII and English. Database components get transliterated Tamil names, such
as `Pezhai` in prose and `pezhai` in C++. Only this README uses Tamil script.
