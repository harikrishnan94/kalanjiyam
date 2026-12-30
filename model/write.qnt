// A write transaction. It is one request that says, in advance, everything that
// it depends on and every key that it changes.
module write {
  import data.* from "./data"
  import token.* from "./token"

  // The range must hold one of these contents. For example, a key has its old
  // value, a range is empty, or a number is large enough.
  type Condition = { range: Range, accepts: Set[State] }

  type Write = {
    // What must be true when the write commits, also for keys that it does not
    // change.
    conditions: Set[Condition],
    // These must still be good when the write commits.
    needs: Set[TokenId],
    changes: Changes,
  }

  def canCommit(state: State, write: Write): bool = and {
    write.conditions.forall(c => c.accepts.contains(state.within(c.range))),
    write.needs.subseteq(tokens.keys()),
  }
}
