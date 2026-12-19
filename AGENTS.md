# AGENTS.md

## Required skills

Apply [plain-prose](.agents/skills/plain-prose/SKILL.md) to all prose, including
user-facing messages, code comments, docs, commit messages, and pull request
descriptions.

Before generating, editing, or reviewing code, read and apply all three code
skills. This includes small fixes, tests, scripts, and code written in chat.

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

- Write repository text in ASCII, including code, comments, and docs.
- Use transliterated Tamil for database components, modules, and subsystems.
  Write `Pezhai` in prose and `pezhai` in Rust, as in `mod pezhai;`.
- Use English for tests, docs, supporting files, and commit messages unless
  asked otherwise. For example, name a recovery test file `tests/recovery.rs`.
- Use English for public Rust APIs when clearer, such as `get` and `put`.

## Rust

- Use the release profile for local builds (`cargo build --release`).
  Use debug builds only when necessary.
- Keep modules focused. Put reusable logic in the library, not in `main.rs`.
- Use the standard library before adding a dependency.
- Document what callers can rely on in public modules, types, and functions.
- Test behavior locally. For example, reopen the store and check what it
  recovered. Add benchmarks once there is behavior to measure.
- Explain why a new component is needed. Agree on the design before
  implementing replication, consensus, or other distributed behavior.

## Docs

- Keep the [README](README.md) focused on what users and developers need.
  Leave out history, including how the work was done, unless describing a release.
- Update the README when the goal, layout, or local commands change.

## Git

- Use short, lowercase branch names. Separate words with `-` (for example,
  `wal-recovery`). Target `main` by default.
- Read the diff before drafting a pull request. State what changed, why,
  and what you verified.
- Keep every commit-message line at most 72 characters.
