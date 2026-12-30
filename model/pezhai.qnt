// Pezhai, the storage engine of one node. It holds one or more shards. Each shard is
// an ordered set of keys, each with a value.
module pezhai {
  // Only the order of keys matters, and nothing about a value does.
  type Key = int
  type Value = str
  type State = Key -> Value

  // From begin up to, but not including, end.
  type Range = { begin: Key, end: Key }
  pure def only(key: Key): Range = { begin: key, end: key + 1 }
  pure def covers(r: Range, key: Key): bool = r.begin <= key and key < r.end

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

  // The range of each shard, and what the shard holds.
  type Pezhai = Range -> State
  pure def fill(shards: Set[Range], state: State): Pezhai =
    shards.mapBy(shard => state.within(shard))
  pure def supports(pezhai: Pezhai, key: Key): bool =
    pezhai.keys().exists(shard => shard.covers(key))
  pure def allShards(pezhai: Pezhai): State =
    combine(pezhai.keys().map(shard => pezhai.get(shard)))
  // Changes all shards at once. Leaves out the keys that are in none of them.
  pure def applyToShards(pezhai: Pezhai, changes: Changes): Pezhai =
    pezhai.keys().mapBy(shard => pezhai.get(shard).apply(changes).within(shard))
}
