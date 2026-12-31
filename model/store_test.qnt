// Examples of what clients can build on the promises in promises.qnt. They show why the
// rules are needed, but they are not the proof.
//
// Each scenario is a module with start, step, and safe, and is listed in
// CMakeLists.txt. Most have a second one that breaks a rule, and must fail. To see the
// steps that lead to the failure:
//
//   scripts/quint.sh verify model/store_test.qnt --main=on_call_untracked \
//     --init=start --invariant=safe --backend=tlc
//
// The checker needs an end to the numbers of transactions and leaders. So each scenario
// starts at most MAX_TRANSACTIONS, and a group has at most MAX_TERM leaders.

// Starts the store with one shard or with three. So most scenarios run with both. They
// use keys 1 to 3, which are always in one shard. Most groups have only one process,
// because promises.qnt proves that more of them act like one.
module any_shards {
  import pezhai.* from "./pezhai"
  import raft.* from "./raft"
  import route.* from "./route"
  import kalanjiyam.* from "./kalanjiyam"

  pure val MAX_TERM = 3
  pure val FIRST_KEYS = leaf({ begin: 1, end: 4 })
  pure val ONE_SHARD: Layout = Map(1 -> { processes: [1], shards: Set(FIRST_KEYS) })
  pure val THREE_LEAVES: Layout = Map(
    1 -> {
      processes: [1],
      shards: Set(leaf({ begin: 4, end: 6 }), { level: 1, range: { begin: 1, end: 7 } })
    },
    2 -> { processes: [2], shards: Set(FIRST_KEYS, leaf(only(6))) })
  pure val TWO_GROUPS: Layout = Map(
    1 -> { processes: [1], shards: Set(FIRST_KEYS, { ...FIRST_KEYS, level: 1 }) },
    2 -> { processes: [2], shards: Set() })
  pure val THREE_PROCESSES: Layout =
    Map(1 -> { processes: [1, 2, 3], shards: Set(FIRST_KEYS) })

  action startWith(first: State): bool = {
    nondet layout = Set(ONE_SHARD, THREE_LEAVES).oneOf()
    initWith(layout, first)
  }

  // What the store does by itself, up to MAX_TERM.
  action storeStep = any {
    copyWrites,
    all {
      groups.keys().forall(g => copiesOf(g).newestTerm(copiesOf(g).keys()) < MAX_TERM),
      startLeader,
    },
  }
}

// Transactions that always write or remove keys 1 and 2 together.
module all_or_nothing {
  import pezhai.* from "./pezhai"
  import raft.* from "./raft"
  import transaction.* from "./transaction"
  import kalanjiyam.* from "./kalanjiyam"
  import any_shards.*

  pure val MAX_TRANSACTIONS = 3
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

  action step = any {
    all { nextTransaction <= MAX_TRANSACTIONS, beginReadWrite(1) },
    change,
    storeStep,
  }

  val together = or {
    state.keys().intersect(Set(1, 2)) == Set(),
    and { Set(1, 2).subseteq(state.keys()), state.get(1) == state.get(2) },
  }
  // A group has only the keys of its shards.
  val keysAreRight = groups.keys().forall(g => committed(g).after().keys().forall(k =>
    shardsOf(g).exists(s => s.range.covers(k))))
  val safe = together and keysAreRight

  // Checks the state, and the status of these transactions.
  action check(expected: State, statuses: TransactionId -> Status): bool = all {
    assert(state == expected),
    assert(statuses.keys().forall(id => statusOf(id) == statuses.get(id))),
    unchanged,
  }

  run otherKeysStayTest = startWith(Map())
    .then(beginReadWrite(1))
    .then(write(1, puts(Map(1 -> "a", 2 -> "b"))))
    .then(beginReadWrite(1))
    .then(write(2, { removes: Set(only(2)), puts: Map(3 -> "c") }))
    .then(check(Map(1 -> "a", 3 -> "c"), Map(1 -> Committed, 2 -> Committed)))

  run putIntoRemovedRangeTest = startWith(Map(1 -> "a", 2 -> "a", 3 -> "a"))
    .then(beginReadWrite(1))
    .then(write(1, { removes: Set({ begin: 1, end: 3 }), puts: Map(2 -> "b") }))
    .then(check(Map(2 -> "b", 3 -> "a"), Map(1 -> Committed)))

  run snapshotShowsTheLatestTest = startWith(Map(1 -> "a"))
    .then(beginRead(1))
    .then(beginReadWrite(1))
    .then(write(2, puts(Map(1 -> "b"))))
    .then(beginRead(1))
    .then(all {
      assert(contents(1, only(1)) == Map(1 -> "a")),
      assert(contents(3, only(1)) == Map(1 -> "b")),
      unchanged,
    })

  // The write depends only on what its transaction has read.
  run writeWithoutReadsCommitsTest = startWith(Map(1 -> "a"))
    .then(beginReadWrite(1))
    .then(beginReadWrite(1))
    .then(write(2, puts(Map(1 -> "b"))))
    .then(write(1, puts(Map(1 -> "c"))))
    .then(check(Map(1 -> "c"), Map(1 -> Committed, 2 -> Committed)))

  // The snapshot still shows the old value, so the read is out of date at once.
  run readAfterAnotherWriteTest = startWith(Map(1 -> "a"))
    .then(beginReadWrite(1))
    .then(beginReadWrite(1))
    .then(write(2, puts(Map(1 -> "b"))))
    .then(read(1, only(1)))
    .then(write(1, puts(Map(2 -> "x"))))
    .then(check(Map(1 -> "b"), Map(1 -> Aborted, 2 -> Committed)))

  // Transactions 1 and 3 have read a key that transaction 2 changes. Only 3 depends
  // on that key.
  run onlyWatchedRangesCountTest = startWith(Map(1 -> "a", 2 -> "a"))
    .then(beginReadWrite(1))
    .then(beginReadWrite(1))
    .then(beginReadWrite(1))
    .then(read(1, { begin: 1, end: 3 }))
    .then(read(3, { begin: 1, end: 3 }))
    .then(write(2, puts(Map(2 -> "b"))))
    .then(write(3, puts(Map(1 -> "d"))))
    .then(writeWatching(1, puts(Map(1 -> "c")), Set(only(1))))
    .then(check(Map(1 -> "c", 2 -> "b"),
      Map(1 -> Committed, 2 -> Committed, 3 -> Aborted)))

  run watchedRangeMustBeReadTest = startWith(Map())
    .then(beginReadWrite(1))
    .then(read(1, only(1)))
    .then(writeWatching(1, puts(Map(1 -> "a")), Set(only(2))))
    .fail()

  // What transaction 1 has read is true again.
  run valueThatComesBackTest = startWith(Map(1 -> "a"))
    .then(beginReadWrite(1))
    .then(read(1, only(1)))
    .then(beginReadWrite(1))
    .then(write(2, puts(Map(1 -> "b"))))
    .then(beginReadWrite(1))
    .then(write(3, puts(Map(1 -> "a"))))
    .then(write(1, puts(Map(2 -> "x"))))
    .then(check(Map(1 -> "a", 2 -> "x"),
      Map(1 -> Committed, 2 -> Committed, 3 -> Committed)))

  // The client of transaction 1 gets no answer and sends its write again. This does
  // not undo what transaction 2 did in between.
  run writeSentAgainTest = startWith(Map())
    .then(beginReadWrite(1))
    .then(write(1, puts(Map(1 -> "a"))))
    .then(beginReadWrite(1))
    .then(write(2, puts(Map(1 -> "b"))))
    .then(write(1, puts(Map(1 -> "a"))))
    .then(check(Map(1 -> "b"), Map(1 -> Committed, 2 -> Committed)))

  run readOnlyTransactionCannotWriteTest = startWith(Map())
    .then(beginRead(1))
    .then(write(1, puts(Map(1 -> "a"))))
    .fail()

  run endedTransactionCannotWriteTest = startWith(Map())
    .then(beginReadWrite(1))
    .then(endTransaction(1))
    .then(write(1, puts(Map(1 -> "a"))))
    .then(check(Map(), Map(1 -> Aborted)))

  // The write of transaction 1 still waits, but it commits first.
  run waitingWriteCountsTest = initWith(THREE_PROCESSES, Map(1 -> "a"))
    .then(beginReadWrite(1))
    .then(beginReadWrite(1))
    .then(read(2, only(1)))
    .then(write(1, puts(Map(1 -> "b"))))
    .then(write(2, puts(Map(1 -> "c"))))
    .then(check(Map(1 -> "a"), Map(1 -> Running, 2 -> Aborted)))
    .then(copyWrites)
    .then(check(Map(1 -> "b"), Map(1 -> Committed, 2 -> Aborted)))

  // Only process 1 has the write of transaction 1, and only process 1 knows
  // transaction 2.
  run newLeaderAbortsTest = initWith(THREE_PROCESSES, Map(1 -> "a"))
    .then(beginReadWrite(1))
    .then(beginReadWrite(1))
    .then(write(1, puts(Map(1 -> "b"))))
    .then(all { setCopies(1, copiesOf(1).elect(2, Set(2, 3))), keepTransactions })
    .then(check(Map(1 -> "a"), Map(1 -> Aborted, 2 -> Aborted)))
    .then(write(2, puts(Map(1 -> "c"))))
    .then(check(Map(1 -> "a"), Map(1 -> Aborted, 2 -> Aborted)))

  run shardsDoNotAffectEachOtherTest = initWith(THREE_LEAVES, Map(1 -> "a", 4 -> "a"))
    .then(beginReadWrite(1))
    .then(beginReadWrite(4))
    .then(read(1, only(1)))
    .then(read(2, only(4)))
    .then(write(1, { removes: Set({ begin: 1, end: 4 }), puts: Map(2 -> "b") }))
    .then(write(2, puts(Map(5 -> "b"))))
    .then(check(Map(2 -> "b", 4 -> "a", 5 -> "b"), Map(1 -> Committed, 2 -> Committed)))

  // Transaction 2 is still open when the shard moves.
  run shardMovesTest = initWith(TWO_GROUPS, Map(1 -> "a"))
    .then(beginReadWrite(1))
    .then(write(1, puts(Map(1 -> "b"))))
    .then(beginReadWrite(1))
    .then(giveUp(FIRST_KEYS, 2))
    .then(takeOver(FIRST_KEYS))
    .then(updateRoute(FIRST_KEYS, 1))
    .then(updateRoute(FIRST_KEYS, 2))
    .then(updateRoute(FIRST_KEYS, 3))
    .then(forget(FIRST_KEYS))
    .then(beginReadWrite(1))
    .then(write(3, puts(Map(2 -> "c"))))
    .then(all {
      assert(groupOf(FIRST_KEYS) == 2),
      check(Map(1 -> "b", 2 -> "c"),
        Map(1 -> Committed, 2 -> Aborted, 3 -> Committed)),
    })

  run keyOnItsWayMustWaitTest = initWith(TWO_GROUPS, Map())
    .then(giveUp(FIRST_KEYS, 2))
    .then(any { beginRead(1), beginReadWrite(1) })
    .fail()

  // The transaction is in the shard with keys 1 to 3.
  run otherShardIsRefusedTest = initWith(THREE_LEAVES, Map())
    .then(beginReadWrite(1))
    .then(any {
      read(1, only(4)),
      read(1, { begin: 3, end: 5 }),
      write(1, puts(Map(3 -> "a", 4 -> "a"))),
      write(1, removes(Set({ begin: 3, end: 5 }))),
    })
    .fail()

  run keyWithoutShardIsRefusedTest = initWith(THREE_LEAVES, Map())
    .then(any { beginRead(7), beginReadWrite(7) })
    .fail()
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
    beginReadWrite(1),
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
      all { storeStep, current' = current, free' = free },
    }
  }

  val safe = state.within(ROSTER) != Map()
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
    any { all { running(true) == Set(), beginRead(1) }, beginReadWrite(1) },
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
    all { storeStep, found' = found },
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
    all { nextTransaction <= MAX_TRANSACTIONS, beginReadWrite(1), choice' = choice },
    readQueue,
    take,
    endAny,
    all { storeStep, choice' = choice },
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
    all { nextTransaction <= MAX_TRANSACTIONS, beginReadWrite(1) },
    use,
    storeStep,
  }

  val safe = state.keys().contains(ROW) implies state.keys().contains(EXISTS)
}
module drop_table_range {
  import drop_table(WHOLE_RANGE = true).*
}
module drop_table_keys {
  import drop_table(WHOLE_RANGE = false).*
}

// A user changes a password, and logs in. After a change is answered, the old password
// must not work, whatever happens to the processes.
module password {
  import pezhai.* from "./pezhai"
  import raft.* from "./raft"
  import transaction.* from "./transaction"
  import kalanjiyam.* from "./kalanjiyam"
  import any_shards.*

  // Whether a leader asks a majority before it reads.
  const ASK_TO_READ: bool
  // Whether it answers a write only once a majority has it.
  const WAIT_TO_ANSWER: bool

  pure val MAX_TRANSACTIONS = 4
  pure val PASSWORD = 1
  pure val VALUES = Map(1 -> "b", 2 -> "c", 3 -> "d", 4 -> "e")

  // The password after the last change that was answered.
  var current: Value
  // The change that has no answer yet. The user makes only one at a time.
  var sent: Set[TransactionId]
  // The passwords that can be right for each login. It is the current one when the login
  // starts, or the one from the change that has no answer.
  var allowed: TransactionId -> Set[Value]

  action start = all {
    initWith(THREE_PROCESSES, Map(PASSWORD -> "a")),
    current' = "a",
    sent' = Set(),
    allowed' = Map(),
  }

  action login = all {
    nextTransaction <= MAX_TRANSACTIONS,
    if (ASK_TO_READ) beginRead(PASSWORD) else readAlone,
    current' = current,
    sent' = sent,
    allowed' = allowed.put(nextTransaction,
      sent.map(id => VALUES.get(id)).union(Set(current))),
  }
  action readAlone = {
    nondet shard = shards.oneOf()
    val group = groupOf(shard)
    val copies = copiesOf(group)
    nondet leader = copies.keys().filter(p => copies.thinksItLeads(p)).oneOf()
    val copy = copies.get(leader)
    all {
      addTransaction(shard, group, copy.term, copy.writes.after(), true),
      keepGroups,
    }
  }

  action begin = all {
    nextTransaction <= MAX_TRANSACTIONS,
    beginReadWrite(PASSWORD),
    current' = current,
    sent' = sent,
    allowed' = allowed,
  }
  action change = {
    nondet id = transactions.keys().exclude(allowed.keys()).oneOf()
    all {
      sent == Set(),
      write(id, puts(Map(PASSWORD -> VALUES.get(id)))),
      current' = current,
      sent' = Set(id),
      allowed' = allowed,
    }
  }
  action answer = {
    nondet id = sent.oneOf()
    all {
      if (WAIT_TO_ANSWER) statusOf(id) != Running else true,
      unchanged,
      current' = if (WAIT_TO_ANSWER and statusOf(id) == Aborted) current
        else VALUES.get(id),
      sent' = Set(),
      allowed' = allowed,
    }
  }

  action step = any {
    login,
    begin,
    change,
    answer,
    all { storeStep, current' = current, sent' = sent, allowed' = allowed },
  }

  // The old password does not work after a change was answered.
  val safe = allowed.keys().forall(id =>
    allowed.get(id).exists(p => contents(id, only(PASSWORD)) == Map(PASSWORD -> p)))
}
module password_majority {
  import password(ASK_TO_READ = true, WAIT_TO_ANSWER = true).*
}
module password_read_alone {
  import password(ASK_TO_READ = false, WAIT_TO_ANSWER = true).*
}
module password_write_alone {
  import password(ASK_TO_READ = true, WAIT_TO_ANSWER = false).*
}
