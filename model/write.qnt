// A write transaction. It is one request that names, in advance, every key that
// it depends on and every key that it changes.
module write {
  import data.* from "./data"

  type Expected = Is(Value) | Missing

  type Write = {
    // What must be true when the write commits, also for keys that it does not
    // change. A client that read a key to decide on the changes puts it here.
    expects: Key -> Expected,
    changes: Changes,
  }

  pure def observe(state: State, key: Key): Expected =
    if (state.keys().contains(key)) Is(state.get(key)) else Missing

  pure def canCommit(state: State, write: Write): bool =
    write.expects.keys().forall(k => observe(state, k) == write.expects.get(k))
}
