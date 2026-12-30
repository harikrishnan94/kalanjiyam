// Pezhai, the storage engine. It holds an ordered set of keys, each with a value.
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
}
