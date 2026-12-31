// Examples for store.qnt: one transaction fails, both commit, and a range is removed.
module store_examples {
  import pezhai.* from "./pezhai"
  import store.* from "./store"

  // Two transactions read key 1. Then both ask to change it, and the first one commits.
  pure def firstOfTwo(watched: Set[Range]): Store = holding(Map(1 -> "a"))
    .begin(1, only(1))
    .begin(2, only(1))
    .ask(1, { changes: puts(Map(1 -> "b")), watched: watched })
    .ask(2, { changes: puts(Map(1 -> "c")), watched: watched })
    .commit(1)

  run secondOneFailsTest = {
    val store = firstOfTwo(Set(only(1)))
    assert(and {
      not(store.canCommit(2)),
      store.abort(Set(2)).content == Map(1 -> "b"),
      store.abort(Set(2)).aborted == Set(2),
    })
  }
  // A write that does not depend on what the transaction has read cannot fail like this.
  run bothCommitTest = {
    val store = firstOfTwo(Set())
    assert(store.canCommit(2) and store.commit(2).content == Map(1 -> "c"))
  }
  // It removes all keys in a range, and then puts new ones there.
  run removeRangeTest = {
    val changes = { removes: Set({ begin: 1, end: 3 }), puts: Map(2 -> "z") }
    val store = holding(Map(1 -> "a", 2 -> "b", 3 -> "c"))
      .begin(1, { begin: 1, end: 4 })
      .ask(1, { changes: changes, watched: Set() })
      .commit(1)
    assert(store.content == Map(2 -> "z", 3 -> "c"))
  }
}
