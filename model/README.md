# How to read the model

The model says what Kalanjiyam does, without code for disks or networks. It is written in
[Quint](https://quint.sh). A checker goes through every state that a small cluster can
reach, and checks our promises in each of them.

You do not need to know Quint or formal methods. Read in this order:

1. This page. Skip the Quint table at first, and come back when you meet something new.
2. [pezhai.qnt](pezhai.qnt): keys, values, and ranges.
3. [store.qnt](store.qnt): what a client sees.
4. [group.qnt](group.qnt) and [owners.qnt](owners.qnt): one group, and who has which
   shard.
5. [kalanjiyam.qnt](kalanjiyam.qnt): the whole cluster, built from these simple models.

After that, read the real model of any concern, in any order.

## Which file has what

The **simple model** of a concern is the contract with its callers. The **real model**
says how it works, and the proofs show that it keeps this contract. The
[write-model](../.agents/skills/write-model/SKILL.md) skill has the rules for both, and
for the names in them. Each proof that compares the two says at its top how it does this.

| Concern | Simple model | Real model | Proof |
| --- | --- | --- | --- |
| What a client sees | [store](store.qnt) | [kalanjiyam](kalanjiyam.qnt) | [promises](promises.qnt) |
| One log for a group of processes | [log](log.qnt) | [raft](raft.qnt) | [raft_promises](raft_promises.qnt) |
| Transactions of one group | [group](group.qnt) | [transaction](transaction.qnt) | [transaction_promises](transaction_promises.qnt), [transaction_refinement](transaction_refinement.qnt) |
| Which group has a shard, and how a caller finds it | [owners](owners.qnt) | [route](route.qnt), [search](search.qnt) | [tree_promises](tree_promises.qnt), [tree_refinement](tree_refinement.qnt) |
| How a shard moves, with messages only | [moves](moves.qnt) | [messages](messages.qnt) | [messages_promises](messages_promises.qnt) |
| Which group a process is in, and how it joins | [members](members.qnt) | [joining](joining.qnt) | [joining_promises](joining_promises.qnt) |

## What the model must show

The system must do all the interesting things, and some things must never break. So there
are two lists. The promises in them are the **core promises**. The proof files name them
by their labels, for example b7. All other checks are about the contracts, or show that
the proofs notice mistakes.

**a) What the system does.** Such a promise is broken if the thing never happens. Most of
the proofs take as true that a message arrives if it is sent again and again, and that
every group works again at some time, and then finishes its writes.

| | What happens | Promise |
| --- | --- | --- |
| a1 | A search for a key ends at the group that has it. During a move, the new group tells the caller to wait. | `everyCallerCanFindItsKey` in [tree_promises](tree_promises.qnt), `everyAnswerIsRight` in [tree_refinement](tree_refinement.qnt), `callerFindsTheLeader` in [raft_promises](raft_promises.qnt) |
| a2 | Every transaction ends: committed or aborted. | `everyClientGetsAnAnswer` in [promises](promises.qnt), `runningTransactionsCanStillCommit` in [transaction_refinement](transaction_refinement.qnt) |
| a3 | If the answer gets lost, the client can ask again, and gets the right status. | `statusIsRight` in [promises](promises.qnt) |
| a4 | Every move of a shard ends. | `everyMoveEnds` in [messages_promises](messages_promises.qnt) and [tree_promises](tree_promises.qnt) |
| a5 | Shards split, merge, and move, and any key range can become a shard. | None yet, see below |
| a6 | Processes join and leave, and none waits forever. | `noProcessWaitsForever` in [joining_promises](joining_promises.qnt), `everyGroupGetsToChangeMembers` in [tree_promises](tree_promises.qnt), `newMemberHoldsNothingUp` in [raft_promises](raft_promises.qnt) |
| a7 | A group can go on after it loses less than half of its processes. | `groupSurvivesLostProcesses` in [raft_promises](raft_promises.qnt) |
| a8 | A scan across shards ends. | None yet |
| a9 | Groups are created and removed. | None yet |

**b) What never breaks.** These are true after every step. Each proof also tries what can
happen in its own part: a leader fails, a process joins or leaves, a message gets lost, or
a shard moves, splits, or merges.

| | What is always true | Promise |
| --- | --- | --- |
| b1 | Each key is in exactly one shard, and at most one group serves it. | `everyShardHasOneGroup` in [tree_promises](tree_promises.qnt), `groupsHaveTheirShards` in [promises](promises.qnt) |
| b2 | A process is in at most one group. | `processIsInAtMostOneGroup` in [joining_promises](joining_promises.qnt) |
| b3 | In one shard, a transaction sees no record twice and misses none. | `looksLikeOneStore` in [promises](promises.qnt), `readsShowOneMoment` in [store_promises](store_promises.qnt) |
| b4 | The same for a scan across shards. | None yet |
| b5 | A transaction writes everything or nothing. | `committedWritesNeverGetLost` and `uncommittedWritesAreInvisible` in [transaction_promises](transaction_promises.qnt) |
| b6 | A transaction sees one moment, and only committed writes. | `uncommittedWritesAreInvisible` and `newTransactionsSeeCommittedWrites`, same file |
| b7 | A transaction commits only if nothing that it watches has changed. | `commitsHaveNoConflict`, same file |
| b8 | A committed write is never lost, and later transactions see it. | `committedWritesNeverGetLost`, `newTransactionsSeeCommittedWrites`, `durableThenVisibleThenAnswered`, and `durableWritesSurviveTheLeader`, same file. While shards move: `looksLikeOneStore` in [promises](promises.qnt) |
| b9 | "Committed" and "aborted" never change, and a repeated request writes once. | `committedWritesNeverGetLost` and `abortedTransactionsNeverCommit`, same file |
| b10 | An old leader or an old group never answers with old data. | `leaderReadsVisibleEntries` in [raft_promises](raft_promises.qnt), `callersGetTheRightAnswer` in [messages_promises](messages_promises.qnt), `everyAnswerIsRight` in [tree_refinement](tree_refinement.qnt) |
| b11 | All transactions on single shards fit into one order, if each one watches all that it reads. | `looksLikeOneStore` in [promises](promises.qnt), `watchedRangesUnchangedAtCommit` in [store_promises](store_promises.qnt) |
| b12 | No transaction aborts without a reason. | None yet |

`looksLikeOneStore` says that the whole cluster acts like [store](store.qnt).
[store_promises](store_promises.qnt) proves what this one store promises. So b5, b6, b7,
b8, and b9 are also true for the whole cluster. Only "durable" is about one group alone.

What has no proof yet:

- **a1, in part:** the tree must stay as it is during the search.
- **a5:** the proofs go through splits, merges, and moves, and the broken rules with
  `forbids` in their names show this. Nothing shows that every key range can become a
  shard.
- **a6, in part:** no process waits forever, but nothing shows that one ever joins. A
  group can always say no.
- **a8 and b4** wait for transactions across shards.
- **a9:** in the model, all groups are there from the start.
- **b12:** a real group that aborts everything would pass today.

Six more files help:

- [pezhai](pezhai.qnt) has the basic types.
- [store_promises](store_promises.qnt) proves what a client can rely on.
- [store_test](store_test.qnt) has examples.
- [clients](clients.qnt) has the requests that the proofs try.
- [transaction_steps](transaction_steps.qnt) has the steps that both proofs of the
  transactions try.
- [broken_rules.cmake](broken_rules.cmake) breaks one rule at a time, and checks that a
  proof notices it.

## Words

| Word | Meaning |
| --- | --- |
| process | One running program of the cluster. |
| group | A few processes that have the same data. A member is a process in the group. |
| log, entry | The list of everything that a group has agreed on. Each item is an entry. |
| replica | What one process has on its disk: its copy of the log, and the newest leader that it knows. |
| durable | A majority of the group has the entry on disk. So it cannot get lost, even if nobody has noticed this yet. |
| visible | The leader has heard from a majority that the entry is durable. From now on, every new transaction sees it. |
| committed | The write of the transaction is visible. Only now the client can hear this. |
| term | The number of a leader. Each new leader has a higher one. |
| shard | A range of keys. One group serves it. |
| tree | The shards form a tree, like a B+ tree. Each group can have shards on any level. |
| leaf shard | A shard on the lowest level. It has the keys and values of the clients. |
| higher shard | A shard on any other level. It has only ROUTE entries. |
| ROUTE entry | Says for one key which processes have the next lower shard with this key. |
| caller | Whoever calls the part that a file is about. For the tree, this is a client or a process that looks for a key. |
| snapshot | The content when a transaction began. All its reads see this. |
| watched range | Keys that must not change before the transaction commits. |

A write goes through four steps. Each one is atomic, and the leader can fail between any
two of them:

1. **In the log**: the leader has added the write. A new leader can still lose it.
2. **Durable**: a majority has it on disk. It never gets lost.
3. **Visible**: the leader knows this. New transactions see the whole write.
4. **Answered**: the client hears that its transaction is committed.

A shard moves in four steps too, and each step has the same name in all files:

1. **Release**: the old group stops serving the shard. Callers must wait now.
2. **Receive**: the new group has copied the content, and serves the shard.
3. **Update the ROUTE entries**: they name the new group.
4. **Delete the old copy**: the old group forgets the shard.

## How a proof works

A proof file has an action `start` and an action `step`. The checker runs `start`, and
then `step` again and again, in every possible way. After each step, it checks
`allPromisesHold`. If this is false, the checker shows the steps that led there. A promise
with the word `temporal` is about a whole run, so it is not in `allPromisesHold`. The
checker gets it separately.

The end of each proof file sets the numbers of clients, keys, groups, and processes. The
checker tries every order of all steps for these numbers. So a proof shows that nothing
goes wrong in clusters of this size. For larger ones, it is only a strong sign.

## Quint in C++ words

A model has some variables. An action changes them in one step. Everything else only reads
them.

Our own functions are written `f(x)`. Only the built-in ones are written `x.f()`. No
function changes its arguments: `m.put(k, v)` returns a new map, and `m` stays as it is.

**State and steps**

| Quint | C++ |
| --- | --- |
| `var x` | A member variable of the whole system. |
| `action` | A function that changes the state. If one of its conditions is false, the step cannot happen now. |
| `x' = 5` | After this step, `x` is 5. Plain `x` is still the value before the step. |
| `x' = x` | `x` stays as it is. An action must say this for each variable that it does not change. |
| `all { a, b }` | Inside an action: `a` and `b` both hold. They are one step, not two in a row. |
| `any { a, b }` | Inside an action: one of them happens. The checker tries each. |
| `nondet x = s.oneOf()` | Any element of the set `s`. The checker tries each. If `s` is empty, the step cannot happen now. |

**Functions and values**

| Quint | C++ |
| --- | --- |
| `def`, `val` | A `const` member function. It reads the state and changes nothing. |
| `pure def`, `pure val` | A free function or a constant. It does not read the state. |
| `val` inside a function | A `const` local variable. |
| `{ val a = 1  f(a) }` | A block. Its last line is its value. There is no `return`. |
| `x => f`, `_ => f`, `((a, b)) => f` | A lambda: with one parameter, with one that it does not use, with a pair that it takes apart. |
| `and { a, b }`, `or { a, b }` | `a && b`, `a \|\| b` |
| `a implies b` | `!a \|\| b` |
| `a == b` | Compares whole values, also structs, sets, and maps. |

**Types**

| Quint | C++ |
| --- | --- |
| `{ term: int }` | A struct with a field `term`. |
| `{ term: 3, id: 1 }` | A value of such a struct. With `name: value` inside, the braces are a struct and not a block, also after `if (c)`. |
| `{ ...old, term: 3 }` | A copy of the struct `old`, in which only `term` is different. |
| `type T = A \| B(int)` | A `std::variant`, or an `enum class` if no case has data. |
| `match m { \| B(x) => f }` | `std::visit` on such a variant. |
| `Log[entry]`, `a -> b` | A type name in lower case is a template parameter: `Log<Entry>`. |
| `const X` | A template parameter of the module. A proof sets it. |
| `import m(N = 4).*` | Uses the module `m` with `N` set to 4. |
| `export m.*` | Whoever imports this module also gets the names of `m`. |

**Sets**, like `std::set`

| Quint | C++ |
| --- | --- |
| `Set(1, 2)`, `Set()` | A set with these elements, an empty set. |
| `1.to(3)` | The set of 1, 2, and 3. |
| `s.filter(x => c)` | A loop that keeps each `x` for which `c` is true. |
| `s.map(x => f)` | A loop that puts `f` for each `x` into a new set. |
| `s.forall(x => c)`, `s.exists(x => c)` | `std::ranges::all_of`, `std::ranges::any_of` |
| `s.fold(0, (sum, x) => f)` | A loop that starts with 0 and keeps a running result. |
| `s.contains(x)`, `s.subseteq(t)`, `s.size()` | `x` is in `s`, all of `s` is in `t`, the number of elements. |
| `s.union(t)`, `s.intersect(t)`, `s.exclude(t)` | All of both, only what is in both, `s` without the elements of `t`. |
| `tuples(s, t)` | All pairs of one element of `s` and one of `t`. |
| `s.powerset()`, `s.flatten()` | All sets that you can make from elements of `s`, one set from a set of sets. |

**Maps**, like `std::map`. The type is `K -> V`.

| Quint | C++ |
| --- | --- |
| `Map(k -> v)`, `Map()` | A map in which `k` has the value `v`, an empty map. |
| `ks.mapBy(k => v)` | A loop that builds a map: for each key `k`, the value `v`. |
| `m.get(k)`, `m.keys()` | `m.at(k)`, the set of all keys. |
| `m.put(k, v)` | A copy of `m` in which `k` has the value `v`. |
| `m.set(k, v)` | The same, but `k` must be in `m` already. |

**Lists**, like `std::vector`. The type is `List[T]`.

| Quint | C++ |
| --- | --- |
| `[a, b]`, `l[0]`, `l.length()` | A list, its first element, its size. |
| `l.append(x)`, `l.slice(0, n)` | A copy of `l` with `x` at the end, a copy of its first `n` elements. |
| `l.indices()` | The set of all positions, from 0. |
| `l.foldl(0, (sum, x) => f)` | Like `fold`, in the order of the list. |

**Proofs and examples**

| Quint | Meaning |
| --- | --- |
| `temporal` | A promise about a whole run, and not about one state. |
| `always(c)`, `eventually(c)` | `c` is true in every state from now on, in at least one of them. |
| `always(eventually(c))` | Again and again, `c` is true. |
| `eventually(always(c))` | At some time `c` gets true, and then stays true. |
| `strongFair(a, vars)` | If the step `a` is possible again and again, it happens at some time. |
| `run`, `assert(c)` | One example with fixed steps, a check in it. |
