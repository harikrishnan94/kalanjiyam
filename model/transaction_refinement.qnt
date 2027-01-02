// TRANSACTION REFINEMENT: a real group keeps the contract of the simple group.
//
// Proof that compares transaction.qnt with group.qnt. transaction_promises.qnt is about
// the real group alone. This file is about both.
//
// WHY WE NEED IT
//
// kalanjiyam.qnt is the whole cluster. With real groups, it would have far too many
// states. So it uses the contract in place of each real group. This is right only if each
// real group keeps the contract:
//
//   If something can never happen with the contract, then it can never happen with the
//   real group.
//
// HOW THE PROOF WORKS
//
// The checker runs a real group and a simple group side by side, like a class and its
// mock in a test. Both get the same calls. After each step, both must look the same from
// outside:
//
//   real group      begin    write in the log    durable    visible
//                     |                                        |
//   simple group    begin         ( nothing changes )        commit
//
// To begin and to give up are one step in both. Every other call of the real group adds
// an entry to the log, and it is finished when this entry is visible. At this moment, the
// simple group does the whole call at once.
//
// The real group can also abort transactions when no call finishes: a new leader comes,
// an entry changes their shard, or a watched range has changed. The contract allows this
// at any time. So the simple group then aborts the same ones.
//
// WHAT IT DOES NOT SHOW
//
// It does not show that the real group accepts each call that the contract allows, or
// that a call ever finishes. A real group that does nothing would pass too. Only one
// thing about this is here: runningTransactionsCanStillCommit.
//
// The sizes of each proof are at the end.
module transaction_refinement {
  import pezhai.* from "./pezhai"
  import log.* from "./log"
  import store.* from "./store"
  import group.* from "./group"
  import transaction.* from "./transaction"
  // The steps, and the sizes that each proof at the end sets. Without the export, the
  // proofs at the end could not use them.
  import transaction_steps.* from "./transaction_steps"
  export transaction_steps.*

  // ===== 1. THE SIMPLE GROUP THAT RUNS BESIDE THE REAL ONE =====

  var simpleGroup: Group

  // ===== 2. HOW THE REAL GROUP LOOKS FROM OUTSIDE =====

  // Only what is visible counts. So a transaction whose write waits in the log still
  // runs. The content of a released shard is not here, see releasedContentStays.
  def realGroupFromOutside: Group = {
    val visibleShards = shardsAfterEntries(visibleEntries(log))
    val visibleContent = contentAfterEntries(visibleEntries(log))
    val keysOfShards = visibleShards.map(shard => keysInRange(shard)).flatten()
    val allIds = transactions.keys()
    val runningIds = allIds.filter(id => isRunning(id))
    val committed = allIds.filter(id => isCommitted(id))
    {
      shards: visibleShards,
      store: {
        content: visibleContent.keys().intersect(keysOfShards)
          .mapBy(key => visibleContent.get(key)),
        runningTransactions: runningIds.mapBy(id => {
          allowedRange: transactions.get(id).shard,
          snapshot: transactions.get(id).snapshot,
        }),
        committedIds: committed,
        abortedIds: allIds.exclude(runningIds).exclude(committed),
      },
    }
  }

  // The simple group, after it has aborted what the real one has aborted without a call.
  // The variable simpleGroup does not have this yet for the last step, because a step
  // cannot read the state that it makes.
  def simpleGroupAfterAborts: Group = {
    val stillRunning = realGroupFromOutside.store.runningTransactions.keys()
    groupAfterAbort(simpleGroup,
      simpleGroup.store.runningTransactions.keys().exclude(stillRunning))
  }

  // ===== 3. THE CALL THAT FINISHES NEXT =====

  // The entry at the place log.visibleCount gets visible next. This is about the call
  // that has added it to the log. These two say what group.qnt says about it: BEFORE, and
  // AFTER.

  def nextCallIsAllowed: bool = {
    val group = simpleGroupAfterAborts
    val place = log.visibleCount
    if (not(callsInLog.keys().contains(place))) {
      val id = log.entries[place].transactionId
      canCommit(group.store, id, requestsSent.get(id))
    }
    else match callsInLog.get(place) {
      | ReleaseShard(shard) => groupCanRelease(group, shard)
      | ReceiveShard(c) => groupCanReceive(group, c.shard, c.content)
      | SplitShard(c) => groupCanSplit(group, c.shard, c.key)
      | MergeShards(c) => groupCanMerge(group, c.first, c.second)
      | UpdateRoutes(newEntries) => groupCanUpdateRoutes(group, newEntries)
      | AddLevel(c) => groupCanReceive(group, c.shard, c.content) and
          groupCanUpdateRoutes(
            groupAfterReceive(group, c.shard, c.content), c.entriesAbove)
      | RemoveLevel(c) => groupCanRelease(group, c.shard) and
          groupCanUpdateRoutes(groupAfterRelease(group, c.shard), c.entriesAbove)
    }
  }

  def simpleGroupAfterNextCall: Group = {
    val group = simpleGroupAfterAborts
    val place = log.visibleCount
    if (not(callsInLog.keys().contains(place))) {
      val id = log.entries[place].transactionId
      groupAfterCommit(group, id, requestsSent.get(id))
    }
    else match callsInLog.get(place) {
      | ReleaseShard(shard) => groupAfterRelease(group, shard)
      | ReceiveShard(c) => groupAfterReceive(group, c.shard, c.content)
      | SplitShard(c) => groupAfterSplit(group, c.shard, c.key)
      | MergeShards(c) => groupAfterMerge(group, c.first, c.second)
      | UpdateRoutes(newEntries) => groupAfterRouteUpdate(group, newEntries)
      | AddLevel(c) => groupAfterRouteUpdate(
          groupAfterReceive(group, c.shard, c.content), c.entriesAbove)
      | RemoveLevel(c) =>
          groupAfterRouteUpdate(groupAfterRelease(group, c.shard), c.entriesAbove)
    }
  }

  // ===== 4. THE PROMISES: true after every step =====

  // BEFORE: the real group finishes a call only if the contract allows it.
  val finishedCallsAreAllowed =
    log.visibleCount < log.durableCount implies nextCallIsAllowed

  // AFTER: nobody can tell the real group from the simple one.
  val looksLikeSimpleGroup = realGroupFromOutside == simpleGroupAfterAborts

  // RELEASE: the caller gets the content of the shard. The new group can copy it at any
  // later time. So it must stay as it was just before the release, until a shard with one
  // of its keys comes back.
  val releasedContentStays = visibleEntries(log).indices().forall(i =>
    log.entries[i].shardsRemoved.forall(shard => {
      val keyHasComeBack = visibleEntries(log).indices().exists(later =>
        later >= i and log.entries[later].shardsAdded.exists(added =>
          not(rangesShareNoKey(shard, added))))
      val contentBefore = contentAfterEntries(log.entries.slice(0, i))
      val contentNow = contentAfterEntries(visibleEntries(log))
      keyHasComeBack or
        contentInRange(contentBefore, shard) == contentInRange(contentNow, shard)
    }))

  // Core promise a2, inside one group:
  // No client waits for something that can never happen. If a transaction still runs,
  // then its write is in the log, or its leader still waits for the request. So if the
  // leader refuses a write, or a new leader comes, the transaction aborts at once. The
  // comparison above cannot show this: from outside, nothing happens if it is wrong.
  val runningTransactionsCanStillCommit =
    realGroupFromOutside.store.runningTransactions.keys().forall(id => or {
      logHasWriteOf(log.entries, id),
      and {
        transactions.get(id).leaderTerm == log.leaderTerm,
        not(requestsSent.keys().contains(id)),
      },
    })

  val allPromisesHold = and {
    finishedCallsAreAllowed,
    looksLikeSimpleGroup,
    releasedContentStays,
    runningTransactionsCanStillCommit,
  }

  // ===== 5. THE STEPS: both groups side by side =====

  action start = all {
    groupStarts,
    simpleGroup' = { shards: Set(ALL_KEYS), store: newStore(FIRST_CONTENT) },
  }

  // These are all steps of transaction_steps.qnt.
  action step = any {
    {
      nondet id = 1.to(transactions.keys().size() + 1).oneOf()
      nondet shard = ALL_RANGES.oneOf()
      all {
        transactionBegins(id, shard),
        simpleGroup' = groupAfterBegin(simpleGroupAfterAborts, id, shard),
      }
    },
    all { entryBecomesVisible, simpleGroup' = simpleGroupAfterNextCall },
    {
      nondet id = transactions.keys().oneOf()
      all {
        transactionEnds(id),
        simpleGroup' = groupAfterAbort(simpleGroupAfterAborts, Set(id)),
      }
    },
    all { somethingElseHappens, simpleGroup' = simpleGroupAfterAborts },
  }
}

// ===== 6. THE PROOFS: each one goes through every case for its sizes =====

// 4 clients on 1 key, and 2 new leaders.
module refinement_clients {
  import transaction_refinement(CLIENT_COUNT = 4, ALL_KEYS = { begin: 1, end: 2 },
    MAX_NEW_LEADERS = 2, MAX_SHARD_CHANGES = 0, WITH_LEVEL_CHANGES = false).*
}

// 4 clients on 1 key, 1 new leader, and the group can release the shard.
module refinement_give_up {
  import transaction_refinement(CLIENT_COUNT = 4, ALL_KEYS = { begin: 1, end: 2 },
    MAX_NEW_LEADERS = 1, MAX_SHARD_CHANGES = 1, WITH_LEVEL_CHANGES = false).*
}

// 3 clients on 1 key, and 1 new leader. The shard can go away and come back.
module refinement_moves {
  import transaction_refinement(CLIENT_COUNT = 3, ALL_KEYS = { begin: 1, end: 2 },
    MAX_NEW_LEADERS = 1, MAX_SHARD_CHANGES = 2, WITH_LEVEL_CHANGES = false).*
}

// 2 clients on 1 key, 3 new leaders, and 3 changes of the shard.
module refinement_leaders {
  import transaction_refinement(CLIENT_COUNT = 2, ALL_KEYS = { begin: 1, end: 2 },
    MAX_NEW_LEADERS = 3, MAX_SHARD_CHANGES = 3, WITH_LEVEL_CHANGES = false).*
}

// 2 clients on 2 keys, in one or two shards, 1 new leader, and 2 changes. These can also
// be ROUTE entries that change, and levels that come and go.
module refinement_splits {
  import transaction_refinement(CLIENT_COUNT = 2, ALL_KEYS = { begin: 1, end: 3 },
    MAX_NEW_LEADERS = 1, MAX_SHARD_CHANGES = 2, WITH_LEVEL_CHANGES = true).*
}

// The same with 1 client on 3 keys, and 3 changes.
module refinement_levels {
  import transaction_refinement(CLIENT_COUNT = 1, ALL_KEYS = { begin: 1, end: 4 },
    MAX_NEW_LEADERS = 1, MAX_SHARD_CHANGES = 3, WITH_LEVEL_CHANGES = true).*
}

// 1 client on 3 keys, 1 new leader, and 4 changes of the shards.
module refinement_shards {
  import transaction_refinement(CLIENT_COUNT = 1, ALL_KEYS = { begin: 1, end: 4 },
    MAX_NEW_LEADERS = 1, MAX_SHARD_CHANGES = 4, WITH_LEVEL_CHANGES = false).*
}
