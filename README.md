# kalanjiyam

`kalanjiyam` is a distributed, ACID-compliant key-value store.
`Pezhai` is its single-node storage engine.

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

Use ASCII throughout the repository. Use transliterated Tamil for database
components (for example, `Pezhai` in prose and `pezhai` in C++). Use clear
English for supporting files, tests, docs, and commit messages.
