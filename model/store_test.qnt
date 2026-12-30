// Transactions that always write or remove keys 1 and 2 together.
module all_or_nothing {
  import data.* from "./data"
  import write.* from "./write"
  import store.* from "./store"

  action step = {
    nondet change = Set(Put("a"), Put("b"), Remove).oneOf()
    nondet other = Set(Map(), Map(3 -> Put("c")), Map(3 -> Remove)).oneOf()
    commit({
      expects: Map(),
      changes: Set(1, 2).union(other.keys())
        .mapBy(k => if (k < 3) change else other.get(k)),
    })
  }

  val safe = or {
    state.keys().intersect(Set(1, 2)) == Set(),
    and { Set(1, 2).subseteq(state.keys()), state.get(1) == state.get(2) },
  }

  run otherKeysStayTest = init
    .then(commit({ expects: Map(), changes: Map(1 -> Put("a"), 2 -> Put("b")) }))
    .then(commit({ expects: Map(), changes: Map(2 -> Remove, 3 -> Put("c")) }))
    .then(all { assert(state == Map(1 -> "a", 3 -> "c")), state' = state })
}

// Two doctors are on call, and each has a key while that is so. A doctor leaves
// only after reading that the other one is still on call.
module on_call {
  import data.* from "./data"
  import write.* from "./write"
  import store.* from "./store"

  // False: the client does not say that it depends on the other doctor's key.
  const DECLARES_READS: bool

  pure val DOCTORS = Set(1, 2)

  // Doctors who have read that the other one is on call.
  var leaving: Set[Key]

  action start = all {
    state' = DOCTORS.mapBy(_ => "on call"),
    leaving' = Set(),
  }

  action check(doctor: Key): bool = all {
    observe(state, 3 - doctor) == Is("on call"),
    leaving' = leaving.union(Set(doctor)),
    state' = state,
  }

  action leave(doctor: Key): bool = {
    val write = {
      expects: if (DECLARES_READS) Map(3 - doctor -> Is("on call")) else Map(),
      changes: Map(doctor -> Remove),
    }
    all {
      leaving.contains(doctor),
      any { commit(write), reject(write) },
      leaving' = leaving.exclude(Set(doctor)),
    }
  }

  action step = {
    nondet doctor = DOCTORS.oneOf()
    any { check(doctor), leave(doctor) }
  }

  val safe = state.keys() != Set()
}
module on_call_declared {
  import on_call(DECLARES_READS = true).*
}
module on_call_undeclared {
  import on_call(DECLARES_READS = false).*
}
