// STORE EXAMPLES: what clients can do with the store, and what they can build on it.
//
// Examples for store.qnt. They show why its rules are needed. They are not the proof. The
// proof is in store_promises.qnt.
//
// THE STORY
//
// The first module, store_test, runs three short scenes with fixed steps. After it come
// four small applications: doctors on call, an item that moves, a queue of jobs, and a
// table that is dropped. The module any_clients has what they share. The checker tries
// every order of their steps.
//
// CMakeLists.txt lists the modules that go through every state. They come in pairs. The
// second one of each pair breaks a rule for clients, and it must fail. To see how it
// fails:
//
//   scripts/quint.sh verify model/store_test.qnt --main=on_call_unwatched \
//     --init=start --invariant=allPromisesHold --backend=tlc

// ===== 1. SCENES WITH FIXED STEPS =====

module store_test {
  import pezhai.* from "./pezhai"
  import store.* from "./store"

  // Transactions 1 and 2 both begin when key 1 has the value "a". Then both ask to change
  // it, and transaction 1 commits.
  pure def storeAfterFirstCommits(watchedRanges: Set[KeyRange]): Store = {
    val firstRequest =
      { batch: batchThatPuts(Map(1 -> "b")), watchedRanges: watchedRanges }
    val secondRequest =
      { batch: batchThatPuts(Map(1 -> "c")), watchedRanges: watchedRanges }
    val atStart = newStore(Map(1 -> "a"))
    val firstBegan = storeAfterBegin(atStart, 1, singleKeyRange(1))
    val bothBegan = storeAfterBegin(firstBegan, 2, singleKeyRange(1))
    val firstAsked = storeAfterRequest(bothBegan, 1, firstRequest)
    val bothAsked = storeAfterRequest(firstAsked, 2, secondRequest)
    storeAfterCommit(bothAsked, 1)
  }

  // Both transactions watch key 1. So the second one cannot commit, and it writes
  // nothing.
  run secondTransactionFailsTest = {
    val store = storeAfterFirstCommits(Set(singleKeyRange(1)))
    val afterAbort = storeAfterAbort(store, Set(2))
    assert(and {
      not(canCommit(store, 2)),
      afterAbort.content == Map(1 -> "b"),
      afterAbort.abortedIds == Set(2),
    })
  }

  // Both transactions watch nothing. So both commit, and the value of the second one
  // stays.
  run bothTransactionsCommitTest = {
    val store = storeAfterFirstCommits(Set())
    assert(canCommit(store, 2) and storeAfterCommit(store, 2).content == Map(1 -> "c"))
  }

  // One batch deletes all keys in a range, and then puts a new one there.
  run batchReplacesRangeTest = {
    val batch =
      { rangesToDelete: Set({ begin: 1, end: 3 }), valuesToPut: Map(2 -> "z") }
    val atStart = newStore(Map(1 -> "a", 2 -> "b", 3 -> "c"))
    val began = storeAfterBegin(atStart, 1, { begin: 1, end: 4 })
    val asked = storeAfterRequest(began, 1, { batch: batch, watchedRanges: Set() })
    assert(storeAfterCommit(asked, 1).content == Map(2 -> "z", 3 -> "c"))
  }
}

// ===== 2. WHAT ALL APPLICATIONS BELOW HAVE IN COMMON =====

// Up to 4 transactions, one after the other or at the same time. Each can use both keys.
module any_clients {
  import pezhai.* from "./pezhai"
  import store.* from "./store"

  // The keys 1 and 2.
  pure val BOTH_KEYS = { begin: 1, end: 3 }

  // The store as it is now.
  var storeNow: Store

  // WHO    a client
  // WHAT   begins the next transaction
  action clientBeginsTransaction = {
    val endedIds = storeNow.committedIds.union(storeNow.abortedIds)
    val id = storeNow.runningTransactions.keys().union(endedIds).size() + 1
    all { id <= 4, storeNow' = storeAfterBegin(storeNow, id, BOTH_KEYS) }
  }

  // WHO    the client of this transaction
  // WHAT   asks to commit this batch
  action clientRequestsCommit(
    id: TransactionId, batch: WriteBatch, watchedRanges: Set[KeyRange]
  ): bool = {
    val request = { batch: batch, watchedRanges: watchedRanges }
    all {
      canRequestCommit(storeNow, id, request),
      storeNow' = storeAfterRequest(storeNow, id, request),
    }
  }

  // WHO    the store
  // WHAT   commits a transaction if it can, or aborts it at any time
  action storeEndsTransaction = {
    nondet id = storeNow.runningTransactions.keys().oneOf()
    any {
      all { canCommit(storeNow, id), storeNow' = storeAfterCommit(storeNow, id) },
      storeNow' = storeAfterAbort(storeNow, Set(id)),
    }
  }
}

// ===== 3. DOCTORS ON CALL: watch all that you have read =====

// Two doctors are on call. Each one has a key while that is so. A doctor leaves only
// after reading that both are on call, and comes back at any time. At least one must
// stay.
module on_call {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import any_clients.*

  // Whether a doctor who leaves watches all that the transaction has read.
  const WATCH_READS: bool

  pure val DOCTORS = Set(1, 2)

  // At least one doctor is on call.
  val allPromisesHold = storeNow.content != Map()

  action start = storeNow' = newStore(DOCTORS.mapBy(_ => "on call"))
  action step =
    any { clientBeginsTransaction, doctorLeavesOrComesBack, storeEndsTransaction }

  action doctorLeavesOrComesBack = {
    nondet id = storeNow.runningTransactions.keys().oneOf()
    nondet doctor = DOCTORS.oneOf()
    val snapshot = storeNow.runningTransactions.get(id).snapshot
    val leaves = batchThatDeletes(Set(singleKeyRange(doctor)))
    val comesBack = batchThatPuts(Map(doctor -> "on call"))
    any {
      all {
        snapshot.keys() == DOCTORS,
        clientRequestsCommit(id, leaves, if (WATCH_READS) Set(BOTH_KEYS) else Set()),
      },
      clientRequestsCommit(id, comesBack, Set()),
    }
  }
}
module on_call_watched {
  import on_call(WATCH_READS = true).*
}
// Must fail: both doctors leave at the same time.
module on_call_unwatched {
  import on_call(WATCH_READS = false).*
}

// ===== 4. AN ITEM THAT MOVES: read from the snapshot =====

// One item moves between two places. A reader looks at one place and then at the other,
// and must find the item exactly once.
module moving_item {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import any_clients.*

  // Where the reader looks: in the "snapshot" of its transaction, or at the store as it
  // is "now".
  const LOOK_AT: str

  pure val PLACES = Set(1, 2)

  // What the reader has found in each place where it has looked. The reader has
  // transaction 1. All others move the item.
  var found: Key -> KeyValues

  // Once the reader has looked at both places, it has found the item in exactly one.
  val allPromisesHold = found.keys() == PLACES implies
    PLACES.filter(place => found.get(place) != Map()).size() == 1

  action start = all { storeNow' = newStore(Map(1 -> "item")), found' = Map() }
  action step = any {
    all { any { clientBeginsTransaction, storeEndsTransaction }, found' = found },
    readerLooksOrItemMoves,
  }

  action readerLooksOrItemMoves = {
    nondet id = storeNow.runningTransactions.keys().oneOf()
    nondet place = PLACES.oneOf()
    val snapshot = storeNow.runningTransactions.get(id).snapshot
    val whatReaderSees = if (LOOK_AT == "snapshot") snapshot else storeNow.content
    val movesItem = { rangesToDelete: Set(BOTH_KEYS), valuesToPut: Map(place -> "item") }
    any {
      all {
        id == 1,
        storeNow' = storeNow,
        found' = found.put(place, contentInRange(whatReaderSees, singleKeyRange(place))),
      },
      all {
        id != 1,
        clientRequestsCommit(id, movesItem, Set()),
        found' = found,
      },
    }
  }
}
module moving_item_snapshot {
  import moving_item(LOOK_AT = "snapshot").*
}
// Must fail: the item moves between the two looks.
module moving_item_now {
  import moving_item(LOOK_AT = "now").*
}

// ===== 5. A QUEUE OF JOBS: watch only what you depend on =====

// Workers read the whole queue, and each takes one job that is free. A worker depends
// only on the job that it takes. So other workers can take other jobs meanwhile.
module job_queue {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import any_clients.*

  // Whether a worker watches the job that it takes, or nothing at all.
  const WATCH_JOB: bool

  pure val JOBS = Set(1, 2)

  // The job that each worker has tried to take. A worker has the number of its
  // transaction.
  var jobTriedBy: TransactionId -> Key

  // No job is given to two workers.
  val allPromisesHold = JOBS.forall(job => {
    val workersWithJob = jobTriedBy.keys().filter(worker =>
      jobTriedBy.get(worker) == job and storeNow.committedIds.contains(worker))
    workersWithJob.size() <= 1
  })

  action start =
    all { storeNow' = newStore(JOBS.mapBy(_ => "free")), jobTriedBy' = Map() }
  action step = any {
    all {
      any { clientBeginsTransaction, storeEndsTransaction },
      jobTriedBy' = jobTriedBy,
    },
    workerTakesJob,
  }

  action workerTakesJob = {
    nondet worker = storeNow.runningTransactions.keys().oneOf()
    nondet job = JOBS.oneOf()
    val snapshot = storeNow.runningTransactions.get(worker).snapshot
    val takesJob = batchThatPuts(Map(job -> "taken"))
    all {
      snapshot.get(job) == "free",
      clientRequestsCommit(worker, takesJob,
        if (WATCH_JOB) Set(singleKeyRange(job)) else Set()),
      jobTriedBy' = jobTriedBy.put(worker, job),
    }
  }
}
module job_queue_watched {
  import job_queue(WATCH_JOB = true).*
}
// Must fail: two workers take the same job.
module job_queue_unwatched {
  import job_queue(WATCH_JOB = false).*
}

// ===== 6. A TABLE THAT IS DROPPED: delete the whole range =====

// Clients add rows to a table. Others drop the table and create it again. A row must not
// be left behind without its table.
module drop_table {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import any_clients.*

  // Whether a client deletes the whole range, or only the keys that it has read.
  const WHOLE_RANGE: bool

  // Key 1 says that the table exists, and key 2 is a row of it.
  pure val TABLE_KEY = 1
  pure val ROW_KEY = 2

  // If there is a row, there is also its table.
  val allPromisesHold = storeNow.content.keys().contains(ROW_KEY) implies
    storeNow.content.keys().contains(TABLE_KEY)

  action start = storeNow' = newStore(Map())
  action step =
    any { clientBeginsTransaction, clientChangesTable, storeEndsTransaction }

  action clientChangesTable = {
    nondet id = storeNow.runningTransactions.keys().oneOf()
    val snapshot = storeNow.runningTransactions.get(id).snapshot
    val createsTable = batchThatPuts(Map(TABLE_KEY -> "table"))
    val addsRow = batchThatPuts(Map(ROW_KEY -> "row"))
    val dropsTable = batchThatDeletes(
      if (WHOLE_RANGE) Set(BOTH_KEYS)
      else snapshot.keys().map(key => singleKeyRange(key)))
    any {
      clientRequestsCommit(id, createsTable, Set()),
      // A row needs the table. So this watches the key of the table.
      all {
        snapshot.keys().contains(TABLE_KEY),
        clientRequestsCommit(id, addsRow, Set(singleKeyRange(TABLE_KEY))),
      },
      // This watches nothing. So no change by another client can keep it from committing.
      clientRequestsCommit(id, dropsTable, Set()),
    }
  }
}
module drop_table_range {
  import drop_table(WHOLE_RANGE = true).*
}
// Must fail: a row that was added meanwhile stays without its table.
module drop_table_keys {
  import drop_table(WHOLE_RANGE = false).*
}
