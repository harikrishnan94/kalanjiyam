// TRANSACTION PROMISES: the seven promises for the transactions of one group.
//
// Proof for transaction.qnt. These seven are all that this file proves:
//
//   b5, b8, b9  A committed write never gets lost.   committedWritesNeverGetLost
//   b5, b6      A write that is not committed is     uncommittedWritesAreInvisible
//               invisible to all others.
//   b6, b8      Each transaction that begins sees    newTransactionsSeeCommittedWrites
//               all committed writes.
//   b8          A write is durable, then visible,    durableThenVisibleThenAnswered
//               and only then the client gets the
//               answer.
//   b8          A durable write survives if the      durableWritesSurviveTheLeader
//               leader fails.
//   b7          A transaction commits only if        commitsHaveNoConflict
//               nothing that it watches has changed.
//   b9          An aborted transaction never         abortedTransactionsNeverCommit
//               commits.
//
// The labels are those of the core promises in README.md.
//
// HOW THE PROOF WORKS
//
// The checker tries every order of the steps in transaction_steps.qnt. After each step,
// it checks the seven promises on the real group itself. Some of them compare it with how
// it was one step before.
//
// The seven promises say nothing about the shards, and nothing about the simple group in
// group.qnt. Both are in transaction_refinement.qnt.
//
// The sizes of each proof are at the end.
module transaction_promises {
  import pezhai.* from "./pezhai"
  import log.* from "./log"
  import store.* from "./store"
  import clients.* from "./clients"
  import transaction.* from "./transaction"
  // The steps, and the sizes that each proof at the end sets. Without the export, the
  // proofs at the end could not use them.
  import transaction_steps.* from "./transaction_steps"
  export transaction_steps.*

  // ===== 1. HOW THE GROUP WAS ONE STEP BEFORE: only the proof remembers this =====

  // The transactions that had begun one step before, each with its snapshot.
  var snapshotsBefore: TransactionId -> KeyValues
  // Which of them were committed, and which were aborted.
  var committedBefore: Set[TransactionId]
  var abortedBefore: Set[TransactionId]
  // The entries that were durable.
  var durableEntriesBefore: List[LogEntry]

  // ===== 2. QUESTIONS THAT THE PROMISES NEED =====

  def committedIds: Set[TransactionId] =
    transactions.keys().filter(id => isCommitted(id))

  // A transaction that is not committed and not running is aborted.
  def abortedIds: Set[TransactionId] =
    transactions.keys().filter(id => not(isCommitted(id)) and not(isRunning(id)))

  // The transactions that began in the last step.
  def newTransactions: Set[TransactionId] =
    transactions.keys().exclude(snapshotsBefore.keys())

  // ===== 3. THE SEVEN PROMISES: true after every step =====

  // Core promises b5, b8, and b9:
  // A committed write never gets lost. The answer stays "committed", and the log has
  // the write on disk, just as the client has sent it. It is there only once: a second
  // time could replace a newer write of someone else, and then that one would be lost.
  val committedWritesNeverGetLost = and {
    committedBefore.subseteq(committedIds),
    committedIds.forall(id => {
      val places = log.entries.indices().filter(i => log.entries[i].transactionId == id)
      and {
        places.size() == 1,
        places.forall(i => i < log.durableCount and
          log.entries[i].batch == requestsSent.get(id).batch),
      }
    }),
  }

  // Core promises b5 and b6:
  // No transaction sees a write that is not committed: one that still waits, one that
  // is only durable, or one that is aborted. And what a transaction sees never changes.
  // This looks for values. A delete leaves no value behind. But if a transaction sees a
  // delete too early, it misses a committed write, and the next promise notices that.
  val uncommittedWritesAreInvisible = and {
    newTransactions.forall(reader => {
      val snapshot = transactions.get(reader).snapshot
      // Each client writes another value, so a value tells who has written it.
      transactions.keys().forall(writer =>
        snapshot.keys().exists(key => snapshot.get(key) == VALUE_OF_CLIENT.get(writer))
          implies isCommitted(writer))
    }),
    snapshotsBefore.keys().forall(id =>
      transactions.get(id).snapshot == snapshotsBefore.get(id)),
  }

  // Core promises b6 and b8:
  // A transaction that begins sees every committed write. So for each key, it sees
  // what the last visible entry that writes this key has left there.
  val newTransactionsSeeCommittedWrites = newTransactions.forall(reader => {
    val visible = visibleEntries(log)
    keysInRange(transactions.get(reader).shard).forall(key => {
      def writesKey(i) = or {
        visible[i].batch.valuesToPut.keys().contains(key),
        visible[i].batch.rangesToDelete.exists(deleted => rangeHasKey(deleted, key)),
      }
      val writes = visible.indices().filter(i => writesKey(i))
      writes.forall(last => writes.forall(i => i <= last) implies
        rangeIsUnchanged({ begin: key, end: key + 1 },
          visible[last].batch.valuesToPut, transactions.get(reader).snapshot))
    })
  })

  // Core promise b8:
  // First a write is durable, then it is visible, and only then the client hears that
  // the transaction is committed. So what is visible now was durable one step before. The
  // second part only repeats isCommitted, to notice if someone changes it.
  val durableThenVisibleThenAnswered = and {
    log.visibleCount <= durableEntriesBefore.length(),
    transactions.keys().forall(id =>
      isCommitted(id) implies logHasWriteOf(visibleEntries(log), id)),
  }

  // Core promise b8:
  // No step loses a durable write. The same is true if the leader fails now, even if
  // nobody knows yet that the write is durable. The next leader can make it visible, and
  // until then its client never hears that the transaction is aborted. No proof here says
  // how long that takes.
  val durableWritesSurviveTheLeader = {
    val logOfNextLeader = logAfterLeaderChange(log)
    and {
      durableEntriesBefore.length() <= log.durableCount,
      durableEntries(log).slice(0, durableEntriesBefore.length()) == durableEntriesBefore,
      durableEntries(logOfNextLeader) == durableEntries(log),
      visibleEntries(logOfNextLeader) == visibleEntries(log),
      canBeVisibleUpTo(logOfNextLeader, log.durableCount),
      transactions.keys().forall(id => logHasWriteOf(durableEntries(log), id) implies
        isCommitted(id) or isRunning(id)),
    }
  }

  // Core promise b7:
  // A transaction commits only if nothing that it watches has changed. So right before
  // its write, each watched range is as in its snapshot. If a transaction watches all
  // that it reads, then it has the same effect as if it ran at this moment, alone. This
  // compares values. So a range that has changed and changed back counts as unchanged.
  val commitsHaveNoConflict = visibleEntries(log).indices().forall(i => {
    val id = log.entries[i].transactionId
    val contentJustBefore = contentAfterEntries(log.entries.slice(0, i))
    id == NO_TRANSACTION or requestsSent.get(id).watchedRanges.forall(watched =>
      rangeIsUnchanged(watched, transactions.get(id).snapshot, contentJustBefore))
  })

  // Core promise b9:
  // An aborted transaction never commits: it stays aborted. When a client hears
  // "aborted", it can do its work again. If the first try could still commit, the work
  // would be done twice.
  val abortedTransactionsNeverCommit = abortedBefore.subseteq(abortedIds)

  val allPromisesHold = and {
    committedWritesNeverGetLost,
    uncommittedWritesAreInvisible,
    newTransactionsSeeCommittedWrites,
    durableThenVisibleThenAnswered,
    durableWritesSurviveTheLeader,
    commitsHaveNoConflict,
    abortedTransactionsNeverCommit,
  }

  // ===== 4. THE STEPS: those of transaction_steps.qnt, and what to remember =====

  action start = all {
    groupStarts,
    snapshotsBefore' = Map(),
    committedBefore' = Set(),
    abortedBefore' = Set(),
    durableEntriesBefore' = [FIRST_ENTRY],
  }

  action step = all {
    somethingHappens,
    snapshotsBefore' = transactions.keys().mapBy(id => transactions.get(id).snapshot),
    committedBefore' = committedIds,
    abortedBefore' = abortedIds,
    durableEntriesBefore' = durableEntries(log),
  }
}

// ===== 5. THE PROOFS: each one goes through every case for its sizes =====

// 4 clients on 1 key, and 2 new leaders.
module transaction_clients {
  import transaction_promises(CLIENT_COUNT = 4, ALL_KEYS = { begin: 1, end: 2 },
    MAX_NEW_LEADERS = 2, MAX_SHARD_CHANGES = 0, WITH_LEVEL_CHANGES = false).*
}

// 4 clients on 1 key, 1 new leader, and the group can release the shard.
module transaction_give_up {
  import transaction_promises(CLIENT_COUNT = 4, ALL_KEYS = { begin: 1, end: 2 },
    MAX_NEW_LEADERS = 1, MAX_SHARD_CHANGES = 1, WITH_LEVEL_CHANGES = false).*
}

// 3 clients on 1 key, and 1 new leader. The shard can go away and come back.
module transaction_moves {
  import transaction_promises(CLIENT_COUNT = 3, ALL_KEYS = { begin: 1, end: 2 },
    MAX_NEW_LEADERS = 1, MAX_SHARD_CHANGES = 2, WITH_LEVEL_CHANGES = false).*
}

// 2 clients on 1 key, 3 new leaders, and 3 changes of the shard.
module transaction_leaders {
  import transaction_promises(CLIENT_COUNT = 2, ALL_KEYS = { begin: 1, end: 2 },
    MAX_NEW_LEADERS = 3, MAX_SHARD_CHANGES = 3, WITH_LEVEL_CHANGES = false).*
}

// 2 clients on 2 keys, in one or two shards, 1 new leader, and 2 changes. These can also
// be ROUTE entries that change, and levels that come and go.
module transaction_splits {
  import transaction_promises(CLIENT_COUNT = 2, ALL_KEYS = { begin: 1, end: 3 },
    MAX_NEW_LEADERS = 1, MAX_SHARD_CHANGES = 2, WITH_LEVEL_CHANGES = true).*
}

// The same with 1 client on 3 keys, and 3 changes.
module transaction_levels {
  import transaction_promises(CLIENT_COUNT = 1, ALL_KEYS = { begin: 1, end: 4 },
    MAX_NEW_LEADERS = 1, MAX_SHARD_CHANGES = 3, WITH_LEVEL_CHANGES = true).*
}

// 1 client on 3 keys, 1 new leader, and 4 changes of the shards.
module transaction_shards {
  import transaction_promises(CLIENT_COUNT = 1, ALL_KEYS = { begin: 1, end: 4 },
    MAX_NEW_LEADERS = 1, MAX_SHARD_CHANGES = 4, WITH_LEVEL_CHANGES = false).*
}
