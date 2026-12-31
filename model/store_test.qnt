// Examples of what clients can do with store.qnt, and what they can build on it. They
// show why the rules are needed, but they are not the proof.
//
// CMakeLists.txt lists the modules that go through every state. They come in pairs, and
// the second one of each pair breaks a rule and must fail. To see how it fails:
//
//   scripts/quint.sh verify model/store_test.qnt --main=on_call_untracked \
//     --init=start --invariant=safe --backend=tlc

// One transaction fails, both commit, and a range is removed.
module store_test {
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

// What all of the following have in common: up to 4 transactions, one after the other or
// at the same time, that can use both keys.
module any_clients {
  import pezhai.* from "./pezhai"
  import store.* from "./store"

  pure val KEYS = { begin: 1, end: 3 }

  var now: Store

  action begins = {
    val id = now.running.keys().union(now.committed).union(now.aborted).size() + 1
    all { id <= 4, now' = now.begin(id, KEYS) }
  }
  action asks(id: TransactionId, changes: Changes, watched: Set[Range]): bool = {
    val request = { changes: changes, watched: watched }
    all { now.canAsk(id, request), now' = now.ask(id, request) }
  }
  // Each transaction commits, or aborts at any time.
  action storeStep = {
    nondet id = now.running.keys().oneOf()
    any { all { now.canCommit(id), now' = now.commit(id) }, now' = now.abort(Set(id)) }
  }
}

// Two doctors are on call, and each has a key while that is so. A doctor leaves only
// after reading that both are on call, and comes back at any time.
module on_call {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import any_clients.*

  // Whether the store keeps track of what the doctors read.
  const TRACKED: bool

  pure val DOCTORS = Set(1, 2)

  action start = now' = holding(DOCTORS.mapBy(_ => "on call"))
  action step = any { begins, asksAny, storeStep }
  action asksAny = {
    nondet id = now.running.keys().oneOf()
    nondet doctor = DOCTORS.oneOf()
    any {
      all {
        now.running.get(id).seen.keys() == DOCTORS,
        asks(id, removes(Set(only(doctor))), if (TRACKED) Set(KEYS) else Set()),
      },
      asks(id, puts(Map(doctor -> "on call")), Set()),
    }
  }
  val safe = now.content != Map()
}
module on_call_tracked {
  import on_call(TRACKED = true).*
}
module on_call_untracked {
  import on_call(TRACKED = false).*
}

// One item moves between two places. A reader looks at one place and then at the other,
// and must find the item exactly once.
module moving_item {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import any_clients.*

  // Where the reader looks: at what its transaction has "seen", or at the store as it is
  // "now".
  const LOOK_AT: str

  pure val PLACES = Set(1, 2)

  // What the reader found in the places where it has looked. It has the first
  // transaction. The others move the item.
  var found: Key -> State

  action start = all { now' = holding(Map(1 -> "item")), found' = Map() }
  action step = any {
    all { any { begins, storeStep }, found' = found },
    looksOrMoves,
  }
  action looksOrMoves = {
    nondet id = now.running.keys().oneOf()
    nondet place = PLACES.oneOf()
    any {
      all {
        id == 1,
        now' = now,
        found' = found.put(place,
          (if (LOOK_AT == "seen") now.running.get(id).seen else now.content)
            .within(only(place))),
      },
      all {
        id != 1,
        asks(id, { removes: Set(KEYS), puts: Map(place -> "item") }, Set()),
        found' = found,
      },
    }
  }
  val safe = found.keys() == PLACES implies
    PLACES.filter(p => found.get(p) != Map()).size() == 1
}
module moving_item_snapshot {
  import moving_item(LOOK_AT = "seen").*
}
module moving_item_now {
  import moving_item(LOOK_AT = "now").*
}

// Workers read the whole queue, and each takes one job that is free. A worker depends
// only on the job that it takes, so workers can take others meanwhile.
module job_queue {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import any_clients.*

  // Whether a worker watches the job that it takes, or nothing at all.
  const WATCH_JOB: bool

  pure val JOBS = Set(1, 2)

  // The job that each worker tried to take. A worker has the number of its transaction.
  var choice: TransactionId -> Key

  action start = all { now' = holding(JOBS.mapBy(_ => "free")), choice' = Map() }
  action step = any {
    all { any { begins, storeStep }, choice' = choice },
    takesJob,
  }
  action takesJob = {
    nondet id = now.running.keys().oneOf()
    nondet job = JOBS.oneOf()
    all {
      now.running.get(id).seen.get(job) == "free",
      asks(id, puts(Map(job -> "taken")), if (WATCH_JOB) Set(only(job)) else Set()),
      choice' = choice.put(id, job),
    }
  }
  // No job is given to two workers.
  val safe = JOBS.forall(job =>
    choice.keys().filter(id => choice.get(id) == job and now.committed.contains(id))
      .size() <= 1)
}
module job_queue_watched {
  import job_queue(WATCH_JOB = true).*
}
module job_queue_unwatched {
  import job_queue(WATCH_JOB = false).*
}

// Clients add rows to a table, and others drop it and create it again. A row must not be
// left behind without its table.
module drop_table {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import any_clients.*

  // Whether a client drops the whole range, or only the keys that it has seen.
  const WHOLE_RANGE: bool

  // Key 1 says that the table exists, and key 2 is a row.
  pure val EXISTS = 1
  pure val ROW = 2

  action start = now' = holding(Map())
  action step = any { begins, asksAny, storeStep }
  action asksAny = {
    nondet id = now.running.keys().oneOf()
    val seen = now.running.get(id).seen
    any {
      asks(id, puts(Map(EXISTS -> "table")), Set()),
      all {
        seen.keys().contains(EXISTS),
        asks(id, puts(Map(ROW -> "row")), Set(only(EXISTS))),
      },
      // This depends on nothing, so it always commits.
      asks(id, removes(if (WHOLE_RANGE) Set(KEYS) else seen.keys().map(k => only(k))),
        Set()),
    }
  }
  val safe = now.content.keys().contains(ROW) implies now.content.keys().contains(EXISTS)
}
module drop_table_range {
  import drop_table(WHOLE_RANGE = true).*
}
module drop_table_keys {
  import drop_table(WHOLE_RANGE = false).*
}
