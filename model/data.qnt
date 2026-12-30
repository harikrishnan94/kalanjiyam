// The data: an ordered set of keys, each with a value.
module data {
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

  type Change = Put(Value) | Remove
  // At most one change for each key.
  type Changes = Key -> Change

  pure def apply(state: State, changes: Changes): State = {
    val removed = changes.keys().filter(k => changes.get(k) == Remove)
    state.keys().union(changes.keys()).exclude(removed).mapBy(k =>
      if (changes.keys().contains(k))
        match changes.get(k) { | Put(value) => value | Remove => "" }
      else state.get(k))
  }
}
