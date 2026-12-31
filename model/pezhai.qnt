// Pezhai, the storage engine of one process. It holds a copy of every shard of its
// process group. Each shard is an ordered set of keys, each with a value.
//
// Taken as true, because known designs such as B-trees and LSM trees do it:
//
// - It finds all keys in a range, in order.
// - It makes all changes of a write or none, also when the process stops in the middle.
// - It still has what it stored when the process comes back.
// - It can still read an older state while a transaction needs it.
module pezhai {
  // Only the order of keys matters, and nothing about a value does.
  type Key = int
  type Value = str
  type State = Key -> Value

  pure def without(entries: a -> b, key: a): a -> b =
    entries.keys().exclude(Set(key)).mapBy(k => entries.get(k))

  // From begin up to, but not including, end.
  type Range = { begin: Key, end: Key }
  pure def only(key: Key): Range = { begin: key, end: key + 1 }
  pure def covers(r: Range, key: Key): bool = r.begin <= key and key < r.end
  pure def includes(r: Range, part: Range): bool =
    r.begin <= part.begin and part.end <= r.end
  pure def keysIn(r: Range): Set[Key] = r.begin.to(r.end - 1)

  // The keys in the range and their values.
  pure def within(state: State, r: Range): State =
    state.keys().filter(k => r.covers(k)).mapBy(k => state.get(k))

  // Removes every key in the ranges, and then puts the values.
  type Changes = { removes: Set[Range], puts: State }
  pure def puts(values: State): Changes = { removes: Set(), puts: values }
  pure def removes(ranges: Set[Range]): Changes = { removes: ranges, puts: Map() }

  pure def apply(state: State, changes: Changes): State = {
    val kept = state.keys().filter(k => not(changes.removes.exists(r => r.covers(k))))
    kept.union(changes.puts.keys()).mapBy(k =>
      if (changes.puts.keys().contains(k)) changes.puts.get(k) else state.get(k))
  }

  // No two of the states have a key in common.
  pure def combine(states: Set[State]): State =
    states.fold(Map(), (sum, state) => sum.apply(puts(state)))

  // A write has the number of its transaction, or 0 if the store itself made it.
  type Write = { id: int, changes: Changes }
  pure def after(writes: List[Write]): State =
    writes.foldl(Map(), (state, w) => state.apply(w.changes))
  pure def has(writes: List[Write], id: int): bool =
    writes.indices().exists(i => writes[i].id == id)

  type Process = int
  // One process's copy of all the shards of its group. raft.qnt keeps the copies of a
  // group the same.
  type Copy = {
    // In order, from the first write of the group on. The last ones may still wait.
    writes: List[Write],
    // The newest leader that this copy knows. Each new leader has a higher term.
    leader: Process,
    term: int,
  }
}
