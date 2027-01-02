---
name: write-model
description: >-
  Builds and proves Quint models. Use when adding, changing, or reviewing a
  model, a contract, a promise, a refinement, a proof size, or a broken rule.
---

# Write a model

Every component gets three things, in this order. Larger models then use its
simple model in place of the real one. This keeps their proofs fast.

1. A **simple model** is the contract: what each call needs and what it gives.
2. A **real model** says how it works, and a proof checks its promises.
3. A **refinement proof** shows that the real model keeps the contract.

In C++ words, these are an interface, a class with its unit tests, and a test
that runs the class and its mock side by side.

Read the documentation of the existing models first, and use their words.

## Simple model: only the contract

The only properties of a simple model are those that a caller can see: what must
be true before each call, and what is true after it. How this is done is not in
it. Of all models that say this, take the one with the fewest states.

Start with two questions: who calls this component, and what can a caller learn
from each call? The callers can be clients or other components.

For each call, write:

- **BEFORE**, the precondition: a function that says whether the call is allowed.
- **AFTER**, the postcondition: a function that takes the state before the call,
  and returns the state after it. A call that is not allowed changes nothing.
- **What the caller gets back.** A call that only reads is part of the contract
  too.

Then make it as small as possible:

- For each field, name the call through which a caller can see it. If there is
  none, remove the field. A lock, a queue, or a request that waits is most often
  how it works, not what it does.
- Make each call one step, also if the real model needs many. Use more steps only
  if another call can show the state in between. Name that call in a comment.
- If two states give the same answers to all calls from now on, make them one
  state.
- Compare the number of states that the checker reports before and after a change.

Two things are easy to forget:

- **What happens without a call** is part of the contract if a caller can notice
  it. For example, a transaction can abort at any time. A simple model that never
  fails lets larger models prove too much.
- **Whether a call ever ends** is not a postcondition. Write this down, and check
  it apart from the contract, see below.

## Real model

- Make each thing that can fail on its own a step of its own. For example, a
  write is first in the log, then durable, then visible, then answered.
- Write one named promise for each thing that must always be true. Agree on the
  list with the user. Do not add a promise, drop one, or make one weaker without
  asking. To close a gap, first look for the promise that should have covered it.
- Choose the sizes so that the interesting cases happen: more than one client, a
  new leader, lost, late, and repeated messages, and a step that stops halfway.
  Use several proofs that are large in one direction each, not one that is large
  in all of them.
- Let the checker try calls that must be refused, such as an id that is used
  already. Also let it try requests with more than one of each thing, such as two
  keys in one range. Otherwise a model that looks only at the first one passes.
- Use the simple models of the components below. Do not use their real models.

## Refinement proof: both side by side

Run the real model and the simple model together, and give both the same calls.

1. Write a function that shows the real state as a caller sees it. It returns the
   type of the simple model.
2. Decide at which step each call is finished in the real model. At that step,
   the simple model does the whole call. At all other steps, it does nothing.
3. If the real model does something without a call, such as an abort, let the
   simple model do the same, if its contract allows it.
4. After each step, check two things. The call that finished was allowed, and
   both models look the same from outside.

The proof must call the whole step of the real model, not its parts. If the real
model makes a choice in this step, such as to agree or to refuse, make the
choice an argument of the step. Then the proof makes the choice, and knows
before the step which call gets finished. Never read this from the state after
the step. Otherwise a mistake in the real model decides what the contract says.

Compare with the call that was really made. It is not enough that some allowed
call leads to the new state. Otherwise a split that does nothing looks like a
step in which nothing happened.

This comparison misses two kinds of mistakes. Add a check for each to the same
proof:

- **What a call gives back**, above all if the caller takes it later. For example,
  a group gives a shard away, and the new group copies it some time later. So the
  old group must still have the right content then.
- **Nothing happens, but something should.** For example, a client waits for an
  answer that can never come.

Use the same steps and the same sizes as the proof of the promises.

Nothing simpler stands behind the topmost contract, the one with the clients. So
prove promises about this contract itself, and compare it with a history of all
calls.

## What this evidence is worth

Promises and a refinement are both needed. Neither one replaces the other. If a
request would remove one of them, first say in plain words what gets lost.

With both, a larger model can rely on the contract for everything that must never
happen. Do not claim more than this:

- The refinement goes in one direction. The real model does nothing that the
  contract forbids. But it can do less, or nothing at all. If a larger model
  needs something to happen, write a `temporal` proof for it.
- What the contract does not show, no larger model can prove. If it needs more,
  the contract misses something that a caller can see.
- It holds for the sizes that the checker tried. For larger ones, it is a strong
  sign and not a proof.

## Show that the proofs notice mistakes

- For each rule of the contract and of the real model, add a broken rule to the
  checks. It breaks the rule in a copy of the model, and names the promise that
  must fail. Do this for the refinement too.
- Make each BEFORE too strict. The refinement must fail. If it does not, this
  call never happens in the proof.
- Make each BEFORE too weak. The refinement notices nothing, because the real
  model only does less. So another check must fail: one about the contract
  alone, one that compares BEFORE with what the real model allows, or the proof
  of a larger model. If none does, nobody relies on this BEFORE.
- If no promise fails, find out why. Either the proof has a gap, the rule is not
  needed, or the proof is too small for the case to happen.
- If you replace a proof, the new one must notice each mistake that the old one
  has noticed. Run both on the same mistakes before you remove the old one.
- Make every proof part of the `model` workflow. Never leave one in a temporary
  folder.

## Names

A reader who is new to Quint must understand a name without looking it up. So use
full words, also if the name gets long. The examples are from a library that lends
books:

| For | Say | Example |
| --- | --- | --- |
| an action | who does what | `readerBorrowsBook` |
| a question with yes or no | a phrase with `is`, `has`, or `can` | `canBorrow` |
| BEFORE of a call | `can` and the call | `canBorrow` |
| AFTER of a call | the thing, `After`, and the call | `libraryAfterBorrow` |
| a promise | a sentence that is always true | `noBookIsLentTwice` |
| a number | what it counts or numbers | `lentCount` |
| a map | what you get for a key | `readerOfBook` |
| a constant, or a size that a proof sets | capital letters | `MAX_READERS` |
| a proof | the model, and what it is about or has many of | `library_readers` |
| a broken rule | the mistake, not the rule | `book_is_lent_twice` |

- Use one word for one thing, and one name for one step, in all files. If a real
  and a simple model have the same call, give it the same name as far as you can.
- Do not use short forms, single letters, or words from formal methods.
- When you replace or rewrite something, keep the names of files, modules, and
  terms. Take a new name only for a new thing, or if the old name would now be
  wrong. Tell the user which names are new.
- Name the files of a model alike: the model itself, and the same name with an
  ending that says promises or refinement.

## Keep it readable

- Write for a C++ developer who is new to Quint, to formal models, and to
  functional programming. Use short comments in plain English, and explain with
  C++ words.
- Start each file with its story: what it is about, and an example. Then use
  numbered sections, with the state first and the steps after it.
- Say above each action WHO does it, WHAT happens, and WHEN it can happen.
- Say in the file what is proved, what is taken as true, and what is only in the
  model, so that no implementation has to copy it.
- Keep a file at about 400 lines or less, and its lines at 90 characters or less.
- Add a state variable only if a promise or a step needs it. Each one makes all
  proofs slower.
- If a model differs from these rules, say so and why in the model itself.

## Before handing off

1. Run the `model` workflow.
2. Ask a reviewer who has not seen your reasoning to look for a mistake that no
   proof notices. Fix what they find before you start on the next model.
3. Update the documentation of the models.
4. Say what is proved, what is taken as true, and what you did not run.
