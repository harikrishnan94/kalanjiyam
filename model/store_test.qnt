// Transactions that always write or remove keys 1 and 2 together.
module store_test {
  import data.* from "./data"
  import store.* from "./store"

  action step = {
    nondet change = Set(Put("a"), Put("b"), Remove).oneOf()
    nondet other = Set(Map(), Map(3 -> Put("c")), Map(3 -> Remove)).oneOf()
    commit(Set(1, 2, 3).filter(k => k < 3 or other.keys().contains(k))
      .mapBy(k => if (k < 3) change else other.get(k)))
  }

  val allOrNothing = or {
    state.keys().intersect(Set(1, 2)) == Set(),
    and { Set(1, 2).subseteq(state.keys()), state.get(1) == state.get(2) },
  }

  run otherKeysStayTest = init
    .then(commit(Map(1 -> Put("a"), 2 -> Put("b"))))
    .then(commit(Map(2 -> Remove, 3 -> Put("c"))))
    .then(all { assert(state == Map(1 -> "a", 3 -> "c")), state' = state })
}
