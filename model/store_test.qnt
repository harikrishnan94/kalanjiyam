// Each scenario is a module with start, step, and safe, and is listed in
// CMakeLists.txt. A second one runs without the protection, and must fail. This
// proves that the check works. To see the steps that lead to the failure:
//
//   scripts/quint.sh verify model/store_test.qnt --main=on_call_untracked \
//     --init=start --invariant=safe --backend=tlc
//
// The checker needs an end to the numbers of transactions. So each scenario starts at
// most MAX_TRANSACTIONS.

// Starts the store with any of these shards. So every scenario runs with all of them.
module any_shards {
  import pezhai.* from "./pezhai"
  import kalanjiyam.* from "./kalanjiyam"

  pure val ONE_NODE = Map(1 -> Set({ begin: 1, end: 4 }))
  pure val ONE_NODE_WITH_THREE_SHARDS = Map(1 -> Set(only(1), only(2), only(3)))
  pure val TWO_NODES = Map(1 -> Set(only(1)), 2 -> Set({ begin: 2, end: 4 }))
  pure val TWO_NODES_WITH_MIXED_SHARDS =
    Map(1 -> Set(only(1), only(3)), 2 -> Set(only(2)))
  pure val MAX_NODES = 2

  action startWith(first: State): bool = {
    nondet shards = Set(
      ONE_NODE,
      ONE_NODE_WITH_THREE_SHARDS,
      TWO_NODES,
      TWO_NODES_WITH_MIXED_SHARDS,
    ).oneOf()
    initWith(shards, first)
  }
}

// Transactions that always write or remove keys 1 and 2 together.
module all_or_nothing {
  import pezhai.* from "./pezhai"
  import transaction.* from "./transaction"
  import kalanjiyam.* from "./kalanjiyam"
  import any_shards.*

  // Whether a transaction waits for the lock before it starts.
  const WAIT: bool

  pure val MAX_TRANSACTIONS = 4
  pure val BOTH = { begin: 1, end: 3 }

  action start = startWith(Map())

  action change = {
    nondet id = transactions.keys().oneOf()
    nondet value = Set("a", "b").oneOf()
    nondet changes = Set(
      puts(Map(1 -> value, 2 -> value)),
      puts(Map(1 -> value, 2 -> value, 3 -> "c")),
      { removes: Set(only(3)), puts: Map(1 -> value, 2 -> value) },
      removes(Set(BOTH)),
      removes(Set(BOTH, only(3))),
      { removes: Set(BOTH), puts: Map(3 -> "c") },
    ).oneOf()
    write(id, changes)
  }

  action begin =
    if (WAIT) beginReadWrite else all { addTransaction(state, false), keepStore }

  action step = any {
    all { nextTransaction <= MAX_TRANSACTIONS, begin },
    change,
    internalStep,
  }

  pure def together(seen: State): bool = or {
    seen.keys().intersect(Set(1, 2)) == Set(),
    and { Set(1, 2).subseteq(seen.keys()), seen.get(1) == seen.get(2) },
  }
  val safe = and {
    locked or together(state),
    transactions.keys().forall(id => together(transactions.get(id).snapshot)),
  }

  // A write, and then the changes on every node.
  run writeAll(id: TransactionId, changes: Changes): bool =
    write(id, changes).then(changeNodes)
  run changeNodes =
    MAX_NODES.reps(_ => if (locked) internalStep else unchanged)

  // Checks the state, and the status of every transaction that has ended.
  action check(expected: State, statuses: TransactionId -> Status): bool =
    all { assert(state == expected), assert(ended == statuses), unchanged }

  run otherKeysStayTest = startWith(Map())
    .then(beginReadWrite)
    .then(writeAll(1, puts(Map(1 -> "a", 2 -> "b"))))
    .then(beginReadWrite)
    .then(writeAll(2, { removes: Set(only(2)), puts: Map(3 -> "c") }))
    .then(check(Map(1 -> "a", 3 -> "c"), Map(1 -> Committed, 2 -> Committed)))

  run putIntoRemovedRangeTest = startWith(Map(1 -> "a", 2 -> "a", 3 -> "a"))
    .then(beginReadWrite)
    .then(writeAll(1, { removes: Set({ begin: 1, end: 3 }), puts: Map(2 -> "b") }))
    .then(check(Map(2 -> "b", 3 -> "a"), Map(1 -> Committed)))

  run snapshotShowsTheLatestTest = startWith(Map(1 -> "a"))
    .then(beginRead)
    .then(beginReadWrite)
    .then(writeAll(2, puts(Map(1 -> "b"))))
    .then(beginRead)
    .then(all {
      assert(contents(1, only(1)) == Map(1 -> "a")),
      assert(contents(3, only(1)) == Map(1 -> "b")),
      unchanged,
    })

  // The write depends only on what its transaction has read.
  run writeWithoutReadsCommitsTest = startWith(Map(1 -> "a"))
    .then(beginReadWrite)
    .then(beginReadWrite)
    .then(writeAll(2, puts(Map(1 -> "b"))))
    .then(writeAll(1, puts(Map(1 -> "c"))))
    .then(check(Map(1 -> "c"), Map(1 -> Committed, 2 -> Committed)))

  // The snapshot still shows the old value, so the read is out of date at once.
  run readAfterAnotherWriteTest = startWith(Map(1 -> "a"))
    .then(beginReadWrite)
    .then(beginReadWrite)
    .then(writeAll(2, puts(Map(1 -> "b"))))
    .then(read(1, only(1)))
    .then(writeAll(1, puts(Map(2 -> "x"))))
    .then(check(Map(1 -> "b"), Map(1 -> Aborted, 2 -> Committed)))

  // Transactions 1 and 3 have read a key that transaction 2 changes. Only 3 depends
  // on that key.
  run onlyWatchedRangesCountTest = startWith(Map(1 -> "a", 2 -> "a"))
    .then(beginReadWrite)
    .then(beginReadWrite)
    .then(beginReadWrite)
    .then(read(1, { begin: 1, end: 3 }))
    .then(read(3, { begin: 1, end: 3 }))
    .then(writeAll(2, puts(Map(2 -> "b"))))
    .then(writeAll(3, puts(Map(1 -> "d"))))
    .then(writeWatching(1, puts(Map(1 -> "c")), Set(only(1))))
    .then(changeNodes)
    .then(check(Map(1 -> "c", 2 -> "b"),
      Map(1 -> Committed, 2 -> Committed, 3 -> Aborted)))

  run watchedRangeMustBeReadTest = startWith(Map())
    .then(beginReadWrite)
    .then(read(1, only(1)))
    .then(writeWatching(1, puts(Map(1 -> "a")), Set(only(2))))
    .fail()

  // What transaction 1 has read is true again.
  run valueThatComesBackTest = startWith(Map(1 -> "a"))
    .then(beginReadWrite)
    .then(read(1, only(1)))
    .then(beginReadWrite)
    .then(writeAll(2, puts(Map(1 -> "b"))))
    .then(beginReadWrite)
    .then(writeAll(3, puts(Map(1 -> "a"))))
    .then(writeAll(1, puts(Map(2 -> "x"))))
    .then(check(Map(1 -> "a", 2 -> "x"),
      Map(1 -> Committed, 2 -> Committed, 3 -> Committed)))

  // The client of transaction 1 gets no answer and sends its write again. This does
  // not undo what transaction 2 did in between.
  run writeSentAgainTest = startWith(Map())
    .then(beginReadWrite)
    .then(writeAll(1, puts(Map(1 -> "a"))))
    .then(beginReadWrite)
    .then(writeAll(2, puts(Map(1 -> "b"))))
    .then(writeAll(1, puts(Map(1 -> "a"))))
    .then(check(Map(1 -> "b"), Map(1 -> Committed, 2 -> Committed)))

  run endedTransactionCannotWriteTest = startWith(Map())
    .then(beginReadWrite)
    .then(endTransaction(1))
    .then(writeAll(1, puts(Map(1 -> "a"))))
    .then(check(Map(), Map(1 -> Aborted)))

  run storeIsLockedUntilAllNodesChangeTest = initWith(TWO_NODES, Map())
    .then(beginReadWrite)
    .then(beginReadWrite)
    .then(write(1, puts(Map(1 -> "a", 2 -> "a"))))
    .then(internalStep)
    .then(all { assert(statusOf(1) == Committed), assert(locked), unchanged })
    .then(any { beginRead, beginReadWrite, write(2, puts(Map(1 -> "b"))) })
    .fail()

  // No shard has key 4.
  run unsupportedKeyCannotBeReadTest = startWith(Map())
    .then(beginRead)
    .then(read(1, { begin: 3, end: 5 }))
    .fail()
  run unsupportedKeyCannotBeWrittenTest = startWith(Map())
    .then(beginReadWrite)
    .then(any { write(1, puts(Map(4 -> "a"))), write(1, removes(Set(only(4)))) })
    .fail()
}
module all_or_nothing_locked {
  import all_or_nothing(WAIT = true).*
}
module all_or_nothing_unlocked {
  import all_or_nothing(WAIT = false).*
}

// Two doctors are on call, and each has a key in ROSTER while that is so. A
// doctor leaves only after reading that both are on call, and comes back at any
// time.
module on_call {
  import pezhai.* from "./pezhai"
  import transaction.* from "./transaction"
  import kalanjiyam.* from "./kalanjiyam"
  import any_shards.*

  // Whether the store keeps track of what the doctors read.
  const TRACKED: bool

  pure val MAX_TRANSACTIONS = 4
  pure val DOCTORS = Set(1, 2)
  pure val ROSTER = { begin: 1, end: 3 }

  // The transaction of each doctor who has one.
  var current: Key -> TransactionId
  // The doctors who have read that both are on call.
  var free: Set[Key]

  action start = all {
    startWith(DOCTORS.mapBy(_ => "on call")),
    current' = Map(),
    free' = Set(),
  }

  action begin(doctor: Key): bool = all {
    not(current.keys().contains(doctor)),
    nextTransaction <= MAX_TRANSACTIONS,
    beginReadWrite,
    current' = current.put(doctor, nextTransaction),
    free' = free,
  }

  action check(doctor: Key): bool = all {
    val id = current.get(doctor)
    all {
      transactions.keys().contains(id),
      contents(id, ROSTER).keys() == DOCTORS,
      if (TRACKED) read(id, ROSTER) else unchanged,
    },
    current' = current,
    free' = free.union(Set(doctor)),
  }

  action finish(doctor: Key, changes: Changes): bool = all {
    write(current.get(doctor), changes),
    current' = current.keys().exclude(Set(doctor)).mapBy(d => current.get(d)),
    free' = free.exclude(Set(doctor)),
  }

  action endAny = {
    nondet id = transactions.keys().oneOf()
    all { endTransaction(id), current' = current, free' = free }
  }

  action step = {
    nondet doctor = DOCTORS.oneOf()
    any {
      begin(doctor),
      all { current.keys().contains(doctor), check(doctor) },
      all { free.contains(doctor), finish(doctor, removes(Set(only(doctor)))) },
      all {
        current.keys().contains(doctor),
        finish(doctor, puts(Map(doctor -> "on call"))),
      },
      endAny,
      all { internalStep, current' = current, free' = free },
    }
  }

  val safe = locked or state.within(ROSTER) != Map()
}
module on_call_tracked {
  import on_call(TRACKED = true).*
}
module on_call_untracked {
  import on_call(TRACKED = false).*
}

// One item moves between two places. A reader looks at one place and then at the
// other, and must find the item exactly once.
module moving_item {
  import pezhai.* from "./pezhai"
  import transaction.* from "./transaction"
  import kalanjiyam.* from "./kalanjiyam"
  import any_shards.*

  // Where the reader looks: at its "snapshot", or at the store as it is "now".
  const LOOK_AT: str

  pure val MAX_TRANSACTIONS = 4
  pure val PLACES = Set(1, 2)

  // What the reader found in the places where it has looked.
  var found: Key -> State

  action start = all { startWith(Map(1 -> "item")), found' = Map() }

  // The reader has one read-only transaction at a time. The others move the item.
  def running(readOnly: bool): Set[TransactionId] =
    transactions.keys().filter(id => transactions.get(id).readOnly == readOnly)

  action begin = all {
    nextTransaction <= MAX_TRANSACTIONS,
    any { all { running(true) == Set(), beginRead }, beginReadWrite },
    found' = found,
  }

  action move = {
    nondet id = running(false).oneOf()
    nondet place = PLACES.oneOf()
    all {
      write(id, { removes: PLACES.map(p => only(p)), puts: Map(place -> "item") }),
      found' = found,
    }
  }

  action look = {
    nondet id = running(true).oneOf()
    nondet place = PLACES.exclude(found.keys()).oneOf()
    all {
      read(id, only(place)),
      found' = found.put(place,
        if (LOOK_AT == "snapshot") contents(id, only(place))
        else state.within(only(place))),
    }
  }

  // The reader forgets what it found, and can start over.
  action end = {
    nondet id = running(true).oneOf()
    all { endTransaction(id), found' = Map() }
  }

  action step = any {
    begin,
    move,
    look,
    end,
    all { internalStep, found' = found },
  }

  val safe = found.keys() == PLACES implies
    PLACES.filter(p => found.get(p) != Map()).size() == 1
}
module moving_item_snapshot {
  import moving_item(LOOK_AT = "snapshot").*
}
module moving_item_now {
  import moving_item(LOOK_AT = "now").*
}

// Workers read the whole queue, and each takes one job that is free. A worker
// depends only on the job that it takes, so workers can take others meanwhile.
module job_queue {
  import pezhai.* from "./pezhai"
  import transaction.* from "./transaction"
  import kalanjiyam.* from "./kalanjiyam"
  import any_shards.*

  // Whether a worker watches the job that it takes, or nothing at all.
  const WATCH_JOB: bool

  pure val MAX_TRANSACTIONS = 3
  pure val JOBS = Set(1, 2)
  pure val QUEUE = { begin: 1, end: 3 }

  // The job that each worker tried to take. A worker has the number of its
  // transaction.
  var choice: TransactionId -> Key

  action start = all { startWith(JOBS.mapBy(_ => "free")), choice' = Map() }

  action take = {
    nondet id = transactions.keys().oneOf()
    nondet job = JOBS.oneOf()
    all {
      hasRead(id, QUEUE),
      contents(id, only(job)) == Map(job -> "free"),
      writeWatching(id, puts(Map(job -> "taken")),
        if (WATCH_JOB) Set(only(job)) else Set()),
      choice' = choice.put(id, job),
    }
  }

  action readQueue = {
    nondet id = transactions.keys().oneOf()
    all { read(id, QUEUE), choice' = choice }
  }

  action endAny = {
    nondet id = transactions.keys().oneOf()
    all { endTransaction(id), choice' = choice }
  }

  action step = any {
    all { nextTransaction <= MAX_TRANSACTIONS, beginReadWrite, choice' = choice },
    readQueue,
    take,
    endAny,
    all { internalStep, choice' = choice },
  }

  // No job is given to two workers.
  val safe = JOBS.forall(job =>
    choice.keys().filter(id => choice.get(id) == job and statusOf(id) == Committed)
      .size() <= 1)
}
module job_queue_watched {
  import job_queue(WATCH_JOB = true).*
}
module job_queue_unwatched {
  import job_queue(WATCH_JOB = false).*
}

// Clients add rows to a table, and others drop it and create it again. A row must
// not be left behind without its table.
module drop_table {
  import pezhai.* from "./pezhai"
  import transaction.* from "./transaction"
  import kalanjiyam.* from "./kalanjiyam"
  import any_shards.*

  // Whether a client drops the whole range, or only the keys in its snapshot.
  const WHOLE_RANGE: bool

  pure val MAX_TRANSACTIONS = 4
  // Key 1 says that the table exists, and key 2 is a row.
  pure val EXISTS = 1
  pure val ROW = 2
  pure val TABLE = { begin: 1, end: 3 }

  action start = startWith(Map())

  action create(id: TransactionId): bool = write(id, puts(Map(EXISTS -> "table")))

  action checkTable(id: TransactionId): bool = read(id, only(EXISTS))
  action addRow(id: TransactionId): bool = all {
    hasRead(id, only(EXISTS)),
    contents(id, only(EXISTS)) != Map(),
    write(id, puts(Map(ROW -> "row"))),
  }

  // Does not read anything first, so it always commits.
  action drop(id: TransactionId): bool = {
    val ranges =
      if (WHOLE_RANGE) Set(TABLE) else contents(id, TABLE).keys().map(k => only(k))
    writeWatching(id, removes(ranges), Set())
  }

  action use = {
    nondet id = transactions.keys().oneOf()
    any { create(id), checkTable(id), addRow(id), drop(id), endTransaction(id) }
  }

  action step = any {
    all { nextTransaction <= MAX_TRANSACTIONS, beginReadWrite },
    use,
    internalStep,
  }

  val safe = or {
    locked,
    state.keys().contains(ROW) implies state.keys().contains(EXISTS),
  }
}
module drop_table_range {
  import drop_table(WHOLE_RANGE = true).*
}
module drop_table_keys {
  import drop_table(WHOLE_RANGE = false).*
}
