# kalanjiyam (களஞ்சியம்)

`kalanjiyam` is a distributed, ACID-compliant key-value store.
`Pezhai` (பேழை) is its single-node storage engine.

It is a storage layer like S3, with transactions and ordered scans built in. It
keeps the data on disks that it manages. A row store, a column store, or an
object store can be built on top of it.

The [model](#model) defines what the store promises.
[kalanjiyam_client.proto](api/kalanjiyam_client.proto) is a sketch of the API. It is
not settled, and where it differs from the model, the model is right.

## Scope of version 1

- **Cluster:** Shards split, merge, and move between nodes automatically. Nodes can
  be added, emptied, and removed.
- **Copies:** Raft keeps 1, 3, or 5 copies of the data, set for the whole cluster.
  With 3 or 5, commits survive the loss of a node. They also survive the loss of a
  zone if no zone holds more than half of the copies of a shard. Checksums find
  damaged data, which is repaired from another copy if there is one.
- **Clients:** The libraries are in Go and C++. They stay thin, because the servers
  coordinate the transactions. Clients and nodes use the same public RPC protocol.
  It is not gRPC, and it sends large values on separate connections.
- **Priorities:** Fast small transactions come before high throughput for large
  values. A large value must not hold up small commits.
- **Threads:** Kalanjiyam controls all its own threads. A library it uses must not
  start threads or run its own event loop.
- **Not included:** SQL and S3 APIs, clusters that span regions, backup and restore,
  erasure coding, a change feed, encryption, logins, scaling to zero nodes, and
  provisioning hardware.

## Build and test

Kalanjiyam is written in C++26 with modules. It builds only with Clang 23 and its
libc++. You also need CMake 4.5 or newer and Ninja.

- macOS: `brew install llvm cmake ninja`
- Linux: install LLVM 23 from [apt.llvm.org](https://apt.llvm.org), including
  libc++, lld, clang-tidy, clang-format, and clang-tools.

Build, run the tests, and check the code with clang-tidy and clang-format:

```sh
cmake --workflow default
```

Run the tests with the sanitizers. The address and thread sanitizers cannot
share a build:

```sh
cmake --workflow address
cmake --workflow thread
```

Format the code:

```sh
cmake --build --preset format
```

Editors that use clangd need the clangd from LLVM 23. It follows imports after the
first build.

## Model

`model/` describes what the store promises, in [Quint](https://quint.sh). It has no
shards, copies, or messages yet. You do not need Clang to work on it.

Install CMake, Ninja, Node.js, and Java 21. The script uses Homebrew on macOS, and apt
on Ubuntu and Debian:

```sh
scripts/install_model_tools.sh
```

Install Quint and run all checks. The first run also downloads the model checker into
`~/.quint`:

```sh
cmake --workflow model
```

A state check goes through every state that a module can reach. It looks for one where
`safe` is false. To see the steps that lead there, run it on one module:

```sh
scripts/quint.sh verify model/store_test.qnt --main=on_call_nothing \
  --init=start --invariant=safe --backend=tlc
```

To try the store out by hand, start a prompt. Enter `init`, then an action
such as the `commit` below, and then `state` to see the result:

```sh
scripts/quint.sh repl --require=model/store.qnt::store
```

```
commit({ conditions: Set(), needs: Set(), changes: Map(1 -> Put("a")) })
```

In VS Code, install the recommended Quint extension, and use the tasks whose names
start with `Model`.

To add a scenario, write a module with `start`, `step`, and `safe` in a `_test.qnt`
file. Then add it to `model/CMakeLists.txt`. Also add one that leaves out the
protection and must fail, so that the check is known to find the problem.

## Layout

- `api/kalanjiyam_client.proto`: a sketch of the API.
- `model/store.qnt`: the store as its users see it. It uses `data.qnt`, `write.qnt`,
  and `token.qnt`.
- `model/store_test.qnt`: scenarios that check the model.
- `scripts`: install the tools, run Quint, and check commit messages.
- `CMakePresets.json`: the builds and workflows above.
- `toolchain.cmake`: where to find LLVM 23 on each system.
- `.agents/skills`: rules for coding agents. `write-cpp` is the C++ guide.

## Contributing

Use ASCII throughout the repository, except for the Tamil spelling of a name in
this README. Use transliterated Tamil for database components (for example,
`Pezhai` in prose and `pezhai` in C++). Use clear English for supporting files,
tests, docs, and commit messages.
