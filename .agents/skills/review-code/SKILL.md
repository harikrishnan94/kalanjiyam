---
name: review-code
description: >-
  Checks code against its intended behavior and verifies findings. Use when
  generating, editing, or reviewing code in a snippet, file, patch, or pull request.
---

# Review code

Check the result against what callers or users can observe. Do not judge it
only by the implementation plan or by the fact that a build passed.

## Set the target

- State the expected behavior, what must not change, and what evidence would
  show the work is done. Do this before generating code. For existing code,
  establish the scope and the version under review.
- Read the changed code or snippet, related tests, and the affected callers.
  Note which inputs take the changed path and which still use the old path.
  For a pull request, use its head commit and take existing reviews into account.

## Try to disprove correctness

- Trace a representative success case and the failure exits of the changed
  path. Check who owns each resource and what the caller sees after an error.
  Where relevant, check empty input, bounds, overflow, repeated calls, races,
  restart behavior, and compatibility with callers and stored data.
- For each suspected issue, name the input or state, trace the reachable path,
  and identify the visible consequence. Try to refute it with the caller,
  type, or test that could make the path impossible. Separate new regressions
  from problems the change leaves incomplete.
- Run the smallest check that exercises the claimed behavior when possible.
  A regression test must fail without the fix. For performance claims,
  measure the affected path with the same setup before and after the change.
  Say when a check is unavailable. Never report an inference as a test result.

## Act on the evidence

- When generating or editing code, fix verified issues within scope and rerun
  the affected checks. Do not broaden the change to clean up unrelated issues.
- When reviewing only, leave the code unchanged. Lead with verified findings
  in order of impact. Give the location, trigger, consequence, and evidence.
  If there are none, say so. List unverified concerns separately and name the
  evidence that would settle them.
- Summarize the result and verification limits. For a pull request, make sure
  findings still apply to the current head. Draft comments when useful, but
  never post them without explicit approval.
