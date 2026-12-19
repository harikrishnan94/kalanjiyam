---
name: reduce-complexity
description: >-
  Finds the simplest design that meets the requirements. Use when generating,
  editing, or reviewing any code, whether or not a diff or pull request exists.
---

# Reduce complexity

Keep the problem and its constraints fixed. Treat the design as a choice.
Simpler code has fewer rules to remember, not necessarily fewer lines.

## Choose the approach

1. Identify the behavior you must add or fix and what must stay the same.
   Trace the affected callers and name the constraints they rely on. For
   an existing change, compare it with the relevant base or prior behavior.
2. Sketch the direct solution first. Look for an existing helper or a
   standard library feature. Check whether a fix at the input boundary or
   data owner eliminates work at several callers.
3. Give each invariant, format rule, or state transition one owner. Prefer
   an interface that makes the valid state clear over one that requires
   each caller to repeat guards or remember the right call order.

## Challenge the result

- Look for wrappers that only forward, flags all callers set the same way,
  and generality with no current requirement. Check call sites, configuration,
  and public uses before declaring any of them unnecessary.
- Look for duplicated decisions, derived values stored as mutable state,
  and adapters between two parts of the same change. Remove scaffolding
  that was needed to build the change but serves no remaining behavior.
- Compare what each alternative adds: state, branches, public API, dependencies,
  and duties for callers. Keep a helper that names a real operation or
  isolates a rule. Do not trade a few lines for hidden work in another layer.
- Trace success and failure through both designs. Preserve error behavior,
  compatibility, concurrency, and measured performance constraints. A check
  that looks redundant can still be necessary after a lock or an `await`.

For example, move repeated input validation to the constructor if all affected
callers pass through it. First check that it rejects the same inputs and fails
before the same side effects.

Apply an in-scope simplification only when the callers and checks support it.
If you cannot establish equivalence, keep the code and name the missing
evidence. In a read-only review, describe the alternative and its trade-off.
