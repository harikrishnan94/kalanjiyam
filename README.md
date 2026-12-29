# kalanjiyam (களஞ்சியம்)

`kalanjiyam` is a distributed, ACID-compliant key-value store.
`Pezhai` (பேழை) is its single-node storage engine.

It is a storage layer like S3, with transactions and ordered scans built in. It
keeps the data on disks that it manages. A row store, a column store, or an
object store can be built on top of it.

## Scope

This section describes version 1.

### Data

- All keys in the cluster are in one order, compared byte by byte. Scans run in
  both directions, and one request can delete a whole range.
- A key is at most 2 KiB. A value is at most 64 MiB and can be empty. The layer
  above splits anything larger.
- Values are opaque bytes. A client can read part of a value.
- A client can split a scan by shard and read the parts in parallel. A shard is
  a range of keys.

### Transactions

- Transactions are fully ACID and can touch any keys on any shards.
- A transaction either reads or writes, never both. A write can still be a
  read-modify-write.
- A read transaction with several queries runs at snapshot isolation. A
  transaction with a single read or write query runs at read committed.
- Reads see the latest commit. A snapshot keeps showing the data as it was when
  the snapshot was taken.
- Many machines can share one snapshot, so all workers of a large query see the
  same data.
- Write transactions are meant to be short. Snapshots can stay open for long.

### Cluster

- Shards split, merge, and move between nodes automatically.
- Nodes can be added. A node can also be emptied and removed. Provisioning the
  hardware is left to the operator.
- Raft keeps 1, 3, or 5 copies of the data, set for the whole cluster. With 3 or
  5 copies, commits survive the loss of a node. With the copies spread over three
  zones, they also survive the loss of a zone.
- Data on disk has checksums. If the cluster keeps more than one copy, a damaged
  copy is repaired from another one.

### Clients

- The client libraries are in Go and C++. Servers coordinate the transactions, so
  the libraries stay thin.
- Clients and nodes use the same public RPC protocol. It sends Protobuf messages,
  followed by the values as raw bytes. Large values use separate connections. It
  is not gRPC, so gRPC clients cannot connect.

### Design rules

- Fast small transactions come before high throughput for large values. A large
  value must not hold up small commits.
- Kalanjiyam controls all its own threads. A library it uses must not start
  threads or run its own event loop.

### Not in version 1

- SQL and S3 APIs. They are separate layers on top.
- Clusters that span regions.
- Backup and restore, erasure coding, and a change feed.
- Encryption and logins.
- Scaling to zero nodes.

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

## Layout

- `CMakePresets.json`: the builds and workflows above.
- `toolchain.cmake`: where to find LLVM 23 on each system.
- `.agents/skills`: rules for coding agents. `write-cpp` is the C++ guide.

## Contributing

Use ASCII throughout the repository, except for the Tamil spelling of a name in
this README. Use transliterated Tamil for database components (for example,
`Pezhai` in prose and `pezhai` in C++). Use clear English for supporting files,
tests, docs, and commit messages.
