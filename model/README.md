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

## Simple and real models

Most concerns have two models. The simple one says what others can rely on. The real one
says how it works. A proof shows that the real one acts like the simple one. The simple
models let you read each concern alone.

| Concern | Simple model | Real model | Proof |
| --- | --- | --- | --- |
| What a client sees | [store](store.qnt) | [kalanjiyam](kalanjiyam.qnt) | [promises](promises.qnt) |
| One log for a group of processes | [log](log.qnt) | [raft](raft.qnt) | [raft_promises](raft_promises.qnt) |
| Transactions of one group | [group](group.qnt) | [transaction](transaction.qnt) | [transaction_promises](transaction_promises.qnt) |
| Which group has a shard, and how a caller finds it | [owners](owners.qnt) | [route](route.qnt), [search](search.qnt) | [tree_promises](tree_promises.qnt) |
| How a shard moves, with messages only | [moves](moves.qnt) | [messages](messages.qnt) | [messages_promises](messages_promises.qnt) |
| How a process joins a group | | [joining](joining.qnt) | [joining_promises](joining_promises.qnt) |

Five more files help:

- [pezhai](pezhai.qnt) has the basic types.
- [store_promises](store_promises.qnt) proves what a client can rely on.
- [store_test](store_test.qnt) has examples.
- [clients](clients.qnt) has the requests that the proofs try.
- [broken_rules.cmake](broken_rules.cmake) breaks one rule at a time, and checks that a
  proof notices it.

## Words

| Word | Meaning |
| --- | --- |
| process | One running program of the cluster. |
| group | A few processes that have the same data. A member is a process in the group. |
| log, entry | The list of everything that a group has agreed on. Each item is an entry. |
| replica | What one process has on its disk: its copy of the log, and the newest leader that it knows. |
| committed | A majority of the group has the entry, so it cannot get lost. |
| term | The number of a leader. Each new leader has a higher one. |
| shard | A range of keys. One group serves it. |
| tree | The shards form a tree, like a B+ tree. Each group can have shards on any level. |
| leaf shard | A shard on the lowest level. It has the keys and values of the clients. |
| higher shard | A shard on any other level. It has only ROUTE entries. |
| ROUTE entry | Says for one key which processes have the next lower shard with this key. |
| caller | A client or a process that looks for a key. |
| snapshot | The content when a transaction began. All its reads see this. |
| watched range | Keys that must not change before the transaction commits. |

A shard moves in four steps, and each step has the same name in all files:

1. **Release**: the old group stops serving the shard. Callers must wait now.
2. **Receive**: the new group has copied the content, and serves the shard.
3. **Update the ROUTE entries**: they name the new group.
4. **Delete the old copy**: the old group forgets the shard.

## Names

| A name like this | is |
| --- | --- |
| `leaderAppendsEntry` | an action: who does what |
| `isRealLeader`, `canCommit` | a question with the answer yes or no |
| `storeAfterCommit` | the new state after a step |
| `isAllowedStoreStep` | a check that compares two states |
| `readsShowOneMoment` | a promise |
| `committedCount`, `leaderTerm` | a number |
| `NO_REQUEST`, `CLIENT_COUNT` | a fixed value, or a size that a proof sets |

## How a proof works

A proof file has an action `start` and an action `step`. The checker runs `start`, and
then `step` again and again, in every possible way. After each step, it checks
`allPromisesHold`. If this is false, the checker shows the steps that led there. A promise
with the word `temporal` is about a whole run, so it is not in `allPromisesHold`. The
checker gets it separately.

Most proofs compare a real model with its simple one. They remember the state before the
last step, and ask whether the simple model could have done the same step.
[store_promises.qnt](store_promises.qnt) is different, because nothing simpler stands
behind the store. So it keeps a history of all commits, and compares the store with it.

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
| `{ ...old, term: 3 }` | A copy of the struct `old`, in which only `term` is different. |
| `type T = A \| B(int)` | A `std::variant`, or an `enum class` if no case has data. |
| `match m { \| B(x) => f }` | `std::visit` on such a variant. |
| `Log[entry]`, `a -> b` | A type name in lower case is a template parameter: `Log<Entry>`. |
| `const X` | A template parameter of the module. A proof sets it. |
| `import m(N = 4).*` | Uses the module `m` with `N` set to 4. |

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
