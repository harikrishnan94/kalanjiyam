---
name: plain-prose
description: >-
  Makes writing clear on the first read. Use for every user-facing message,
  including requests, decisions, notices, and answers, and for repository prose.
---

# Plain prose

Write so the reader knows why the message matters and what to do next.
Give enough context to act without opening the whole conversation.

## Lead with what the reader needs

- **Action:** Name who needs to do what. Say why it matters, what it unblocks,
  and give the exact command, link, or deadline if needed.
- **Decision:** State what must be decided. Recommend an option and give the
  trade-off that makes the other option worth considering. Say what can or
  cannot proceed before the decision.
- **Notice:** Lead with what changed and who or what it affects. State any
  action the reader must take. If none is needed and the reader might expect
  one, say so.
- **Information:** Give the answer or result first. Follow with the evidence,
  limits, or caveats that affect how the reader should use it.

These are choices, not headings to print. Skip routine progress narration.
For a handoff, say what changed, what you verified, and what remains open.
Distinguish a fact from an assumption, and a passing check from an unrun check.

## Cut hedging by default

- Treat hedging as clutter unless it changes the reader's understanding or
  decision. State facts, guarantees, and requests directly. Cut phrases like
  "I think", "it seems", and "potentially" when they add no information.
- Keep conditions, limits, and uncertainty that matter. Name the condition,
  assumption, or missing evidence instead of softening the whole sentence.
  Do not turn an unverified claim into a fact.

## Make each sentence easy to follow

- Keep one idea per sentence and one topic per paragraph. Aim for 20 words
  for an instruction and 25 for a description. Split a sentence when its
  parts are hard to hold together, not just to hit a word count.
- Keep the actor next to the verb and the verb next to its object. Start from
  what the reader already knows and put the new point in the main clause.
- Use familiar words and concrete names. Keep technical terms that carry
  meaning. Unpack long strings of nouns and remove private project shorthand.
- When rewriting, preserve every fact, number, condition, and caveat. If the
  meaning is unclear, ask the author rather than filling it in.

Read the draft once at normal speed. If a line makes you go back, rewrite it.

## Examples

- Decision: "I recommend leaving CI unchanged. Switching its tests to release
  also changes whether they run debug assertions."
- Notice: "The targeted tests passed. I did not run the recovery tests, so
  this does not verify behavior after a restart."
- Hedge: Replace "The retry could potentially write twice if the first
  acknowledgment is lost" with "The retry can write twice if the first
  acknowledgment is lost."
