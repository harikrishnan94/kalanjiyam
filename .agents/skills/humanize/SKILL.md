---
name: humanize
description: >-
  Makes code, comments, and tests understandable without the author's history.
  Use when generating, editing, or reviewing any code, including small changes.
---

# Humanize

Write for someone who knows the codebase but did not see the prompt, the
design discussion, or the order in which you built the change.

## Names and comments

- Read nearby code before choosing names, handling errors, or writing tests.
  Search the repository before renaming a term you do not recognize.
- Use one term for each concept across code, tests, docs, and messages.
  Replace planning labels with names that describe what the thing does.
  Do not rename a public API, setting, or format as a style cleanup.
- Before adding a comment, try making the name or expression clearer. Keep the
  comment if it explains a reason, invariant, ordering constraint, known
  hazard, or external requirement the code cannot express.
- Document a caller-facing guarantee once, at the function or type that
  provides it. Check the guarantee against the actual code. Do not repeat it
  at call sites or turn an implementation detail into a public promise.
- Remove comments that restate the code or narrate plans, reviews, or
  benchmark runs. Keep the reason for an unusual choice if it still matters.

## Tests and cleanup

- Name the behavior being tested, not the helper used to implement it.
  Keep the setup needed to expose that behavior and assert what a caller can
  observe. For example, reopen the store and check what survived rather
  than simply asserting that a flush helper ran.
- Keep distinct boundary and failure cases. Only trim duplicate cases after
  checking that the remaining case covers the same behavior and assertions.
  A system test does not replace a unit test that isolates a guarantee.
- Remove temporary labels, logs, scaffolding, and misleading comments within
  the change. Preserve error behavior and required disclosures. Never weaken
  a test, remove a guard on appearance alone, or leave a stale reference after
  a rename. Use `reduce-complexity` for changes to code structure.

In a read-only review, point out what is unclear and why. Do not edit.
