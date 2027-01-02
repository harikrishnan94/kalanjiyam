# AGENTS.md

## Required skills

Apply [plain-prose](.agents/skills/plain-prose/SKILL.md) to all prose, including
user-facing messages, code comments, docs, commit messages, and pull request
descriptions. Use [pr-description](.agents/skills/pr-description/SKILL.md) to
write or update a pull request.

Before generating, editing, or reviewing code, read and apply the code skills.
This includes small fixes, tests, scripts, and code written in chat.

- Use [write-cpp](.agents/skills/write-cpp/SKILL.md) for all C++. It has the
  rules for modules, lifetime annotations, GSL, coroutines, threads, and C++26.
- Use [write-model](.agents/skills/write-model/SKILL.md) for all Quint models. It
  says which models and proofs each component needs.
- Use [reduce-complexity](.agents/skills/reduce-complexity/SKILL.md) to choose
  the simplest approach that meets the requirements, then check it again
  before handing off.
- Use [humanize](.agents/skills/humanize/SKILL.md) while writing and when
  checking whether someone else can understand the result.
- Use [review-code](.agents/skills/review-code/SKILL.md) to choose checks for
  the expected behavior and verify the finished code before handing off.

Do not wait for an explicit skill request. If your tool does not load a skill,
read the linked file directly. Match the depth of each check to the risk of the
change. A request to review code does not authorize edits.

## Naming

- Write repository text in ASCII, including code, comments, and docs. The one
  exception is the README, which can show a name's Tamil spelling beside it.
- Use transliterated Tamil for database components, modules, and subsystems.
  Write `Pezhai` in prose and `pezhai` in C++, as in `namespace pezhai`.
- Use English for tests, docs, supporting files, and commit messages unless
  asked otherwise. For example, name a recovery test file `tests/recovery.cpp`.
- Use English for public APIs when clearer, such as `get` and `put`.

## C++

- Use C++26 modules with Clang 23, libc++, CMake, and GSL. No other compiler is
  supported. Get the standard library with `import std;`.
- Mark every pointer, reference, or view that outlives a call with the lifetime
  annotation that `write-cpp` names. Own the data if no annotation is right.
- State preconditions with `Expects` and return failures as `std::expected`.
- Write the forms that clang-tidy asks for from the start: trailing return types,
  `[[nodiscard]]`, `const`, and named numbers. `write-cpp` shows all of them.
- Prefer a C++26 feature that Clang 23 supports over an older way to do the same.
- Before handing off, run the `default`, `address`, and `thread` workflows in the
  [README](README.md). They build, test, and check the code.
- Fix the code when a check fails. Do not turn off a warning, check, or test.
  Changing which checks run needs the user's approval.
- The default build is optimized, has debug information, and keeps all run-time
  checks. Use it for local work and for benchmarks.
- Keep files focused. Put reusable logic in the library, not in `main.cpp`.
- Use the standard library and GSL before adding a dependency.
- Document what callers can rely on in module interfaces.
- Test behavior locally. For example, reopen the store and check what it
  recovered. Add benchmarks once there is behavior to measure.
- Explain why a new component is needed. Agree on the design before
  implementing replication, consensus, or other distributed behavior.

## Model

- The Quint model in `model/` is the source of truth for the contract and the spec
  of Kalanjiyam. Read it before you change behavior that it describes.
- It must never go out of date with the source. Change the model and the code
  together, in the same pull request.
- Every component has a simple model, which is only the contract with its callers.
  It also has a real model with proofs of its promises, and a proof that the real
  model keeps the contract. Larger models use the simple model in place of the
  real one. [write-model](.agents/skills/write-model/SKILL.md) has the rules.
- Run the `model` workflow in the [README](README.md) before handing off a change to
  either of them.

## Docs

- Keep the [README](README.md) focused on what users and developers need.
  Leave out history, including how the work was done, unless describing a release.
- Update the README when the goal, layout, or local commands change.

## Temporary files

Put temporary files in `tmp/` at the root of the repository, not in the system's
temporary directory. Git ignores `tmp/`.

## Git

- Use short, lowercase branch names. Separate words with `-` (for example,
  `wal-recovery`). Target `main` by default.
- Keep every commit-message line at most 72 characters.
