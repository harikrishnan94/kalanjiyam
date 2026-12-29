---
name: pr-description
description: >-
  Writes a pull request title and description that make sense from the top
  down. Use when drafting, updating, or shortening a pull request.
---

# Pull request description

Write for an engineer who does not know this part of the code. The top says
what the change does. The rest prepares the reviewer for the diff. A reader
who stops after the top has what they need.

## Title

- Start with a verb. Name what changes and when it applies: "Stop log replay
  at a torn record", not "Improve recovery".
- Use at most 80 characters. Leave out numbers, prefixes such as `fix:`, and
  names that the change adds.

## Body

A small change needs one to three sentences and nothing else. A larger one has
these parts, in this order, without headings:

1. **What it does.** At most three sentences and no list. Start with the effect,
   not with "This PR". Say what goes wrong without the change if the title does
   not.
2. **Numbers.** Only when the change claims to be faster or smaller. Use a table
   of `main`, this change, and the gain. Give the machine and the workload, and
   say where it is not faster.
3. **`How it works:`** The idea, in one or two short paragraphs: what causes the
   problem, and the one move that removes it. Then at most three numbered notes
   on choices that the diff does not explain. Explain a term before you use it.
4. **`Verified:`** What you ran and where, and what you did not run.

Leave out how the design was reached, earlier versions, lists of files or
commits, what does not change, promises of later work, and tool footers.

## Write and post

1. Read the whole diff against `main`. Describe the branch as it is now.
2. Write the draft to `tmp/pr-body.md`. Keep each paragraph on one line, because
   GitHub shows every line break.
3. Check each sentence against the code and each number against its output.
   Remove what you cannot confirm.
4. Read the top alone, then `How it works:` alone. Rewrite any sentence that
   needs the diff to make sense.
5. Show the title and the draft. Post only when the user asked for it, with
   `gh pr create --body-file tmp/pr-body.md`, then read the posted text again.

To update a description, change only what the code no longer matches.
