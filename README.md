# kalanjiyam (களஞ்சியம்)

`kalanjiyam` is a distributed, ACID-compliant key-value store.
`Pezhai` (பேழை) is its single-node storage engine.

It is a storage layer like S3, with transactions and ordered scans built in. It
keeps the data on disks that it manages. A row store, a column store, or an
object store can be built on top of it.

The API has two parts. [kalanjiyam_client.proto](api/kalanjiyam_client.proto)
defines the messages. [kalanjiyam_client.qnt](api/kalanjiyam_client.qnt) defines what
the cluster promises, as a formal model in [Quint](https://quint.sh).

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

Check the client contract after you change it. This needs Node.js and Java 21, and
takes about a minute:

```sh
tests/client_api.sh
```

Editors that use clangd need the clangd from LLVM 23. It follows imports after the
first build.

## Layout

- `api/kalanjiyam_client.proto`: the messages of the API.
- `api/kalanjiyam_client.qnt`: what each request does and which answers it can get.
- `tests/client_api.qnt`: scenarios that check this contract.
- `CMakePresets.json`: the builds and workflows above.
- `toolchain.cmake`: where to find LLVM 23 on each system.
- `.agents/skills`: rules for coding agents. `write-cpp` is the C++ guide.

## Contributing

Use ASCII throughout the repository, except for the Tamil spelling of a name in
this README. Use transliterated Tamil for database components (for example,
`Pezhai` in prose and `pezhai` in C++). Use clear English for supporting files,
tests, docs, and commit messages.
