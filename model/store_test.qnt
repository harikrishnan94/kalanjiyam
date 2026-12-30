// Transactions that always write or remove keys 1 and 2 together.
module all_or_nothing {
  import data.* from "./data"
  import token.* from "./token"
  import write.* from "./write"
  import store.* from "./store"

  pure def plain(changes: Changes): Write =
    { conditions: Set(), needs: Set(), changes: changes }

  action start = init

  action step = {
    nondet change = Set(Put("a"), Put("b"), Remove).oneOf()
    nondet other = Set(Map(), Map(3 -> Put("c")), Map(3 -> Remove)).oneOf()
    commit(plain(Set(1, 2).union(other.keys())
      .mapBy(k => if (k < 3) change else other.get(k))))
  }

  val safe = or {
    state.keys().intersect(Set(1, 2)) == Set(),
    and { Set(1, 2).subseteq(state.keys()), state.get(1) == state.get(2) },
  }

  run otherKeysStayTest = init
    .then(commit(plain(Map(1 -> Put("a"), 2 -> Put("b")))))
    .then(commit(plain(Map(2 -> Remove, 3 -> Put("c")))))
    .then(all { assert(state == Map(1 -> "a", 3 -> "c")), state' = state, keepTokens })

  // A condition looks at the value. A token also notices that the key had
  // another value in between.
  run valueThatComesBackTest = init
    .then(commit(plain(Map(1 -> Put("a")))))
    .then(readForUpdate(7, Set(only(1))))
    .then(commit(plain(Map(1 -> Put("b")))))
    .then(commit(plain(Map(1 -> Put("a")))))
    .then(reject({ ...plain(Map(2 -> Put("x"))), needs: Set(7) }))
    .then(commit({
      ...plain(Map(2 -> Put("x"))),
      conditions: Set({ range: only(1), accepts: Set(Map(1 -> "a")) })
    }))
}

// Two doctors are on call, and each has a key in ROSTER while that is so. A
// doctor leaves only after reading that someone else is on call, and comes back
// at any time.
module on_call {
  import data.* from "./data"
  import token.* from "./token"
  import write.* from "./write"
  import store.* from "./store"

  // How a doctor makes sure that the roster is still as it was: "condition",
  // "token", or "nothing".
  const GUARD: str

  pure val DOCTORS = Set(1, 2)
  pure val ROSTER = { begin: 1, end: 3 }

  // What each doctor who wants to leave has read. The doctor's token has the
  // doctor's number.
  var seen: Key -> State

  action start = all {
    initWith(DOCTORS.mapBy(_ => "on call")),
    seen' = Map(),
  }

  action check(doctor: Key): bool = all {
    not(seen.keys().contains(doctor)),
    state.within(ROSTER).keys() == DOCTORS,
    readForUpdate(doctor, Set(ROSTER)),
    seen' = seen.put(doctor, state.within(ROSTER)),
  }

  action leave(doctor: Key): bool = all {
    seen.keys().contains(doctor),
    val write = {
      conditions:
        if (GUARD == "condition") Set({ range: ROSTER, accepts: Set(seen.get(doctor)) })
        else Set(),
      needs: if (GUARD == "token") Set(doctor) else Set(),
      changes: Map(doctor -> Remove),
    }
    any { commit(write), reject(write) },
    seen' = seen.keys().exclude(Set(doctor)).mapBy(d => seen.get(d)),
  }

  action return(doctor: Key): bool = all {
    commit({ conditions: Set(), needs: Set(), changes: Map(doctor -> Put("on call")) }),
    seen' = seen,
  }

  action step = {
    nondet doctor = DOCTORS.oneOf()
    any {
      check(doctor),
      leave(doctor),
      return(doctor),
      all { expire(doctor), seen' = seen },
    }
  }

  val safe = and {
    state.within(ROSTER) != Map(),
    // While a token is good, what its owner read is still true.
    tokens.keys().intersect(seen.keys()).forall(d => state.within(ROSTER) == seen.get(d)),
  }
}
module on_call_condition {
  import on_call(GUARD = "condition").*
}
module on_call_token {
  import on_call(GUARD = "token").*
}
module on_call_nothing {
  import on_call(GUARD = "nothing").*
}
