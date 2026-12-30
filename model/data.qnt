// The data: an ordered set of keys, each with a value.
module data {
  // Only the order of keys matters, and nothing about a value does.
  type Key = int
  type Value = str
  type State = Key -> Value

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
