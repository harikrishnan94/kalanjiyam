// TRANSACTION PROMISES: the transactions of a real group are as simple as they look.
//
// Proof for transaction.qnt: it acts like the simple group in group.qnt. kalanjiyam.qnt
// then uses only the simple one.
//
// HOW THE PROOF WORKS
//
// The checker tries every order of steps for a few clients, keys, new leaders, and
// changes of the shards. After each step, it looks at the group from outside
// (asSimpleGroup), and compares this with how the group looked one step before
// (stateBefore). The change between the two must be one that the simple group can make.
//
// The sizes of each proof are at the end.
module transaction_promises {
  import pezhai.* from "./pezhai"
  import log.* from "./log"
  import store.* from "./store"
  import clients.* from "./clients"
  import group.* from "./group"
  import transaction.* from "./transaction"

  // ===== 1. THE SIZES: each proof at the end sets them =====

  const CLIENT_COUNT: int
  const ALL_KEYS: KeyRange
  // At most this many new leaders follow the first one. The checker needs an end to this.
  const MAX_NEW_LEADERS: int
  // The group changes its shards at most this many times. The checker needs an end to
  // this too.
  const MAX_SHARD_CHANGES: int
  // Whether these changes include those of ROUTE entries and of tree levels.
  const WITH_LEVEL_CHANGES: bool

  // ===== 2. EXAMPLE CONTENT =====

  // What the group has at the start.
  pure val FIRST_CONTENT = keysInRange(ALL_KEYS).mapBy(_ => "first")
  // What a shard has when it comes from another group. Only its first key has a value. So
  // old content that comes back at another key would show.
  pure def contentFromOtherGroup(shard: KeyRange): KeyValues = Map(shard.begin -> "moved")
  // One ROUTE entry that changes in a higher shard.
  pure def changedRouteEntry(key: Key): KeyValues = Map(key -> "routed")

  // ===== 3. WHAT THE PROOF REMEMBERS: the real group does not have these =====

  // What the group looked like one step before.
  var stateBefore: Group
  // How many entries were committed one step before.
  var committedCountBefore: int
  // The last request that the client of each transaction has sent.
  var requestsSent: TransactionId -> CommitRequest
  // How often the group has changed its shards so far.
  var shardChangesSoFar: int

  // ===== 4. WHAT THE REAL GROUP LOOKS LIKE FROM OUTSIDE =====

  // The simple group that it looks like. There, a transaction has asked to commit as soon
  // as its write is in the log.
  def asSimpleGroup: Group = {
    val allIds = transactions.keys()
    val runningIds = allIds.filter(id => isRunning(id))
    val committed = allIds.filter(id => isCommitted(id))
    {
      content: contentAfterEntries(committedEntries(log)),
      runningTransactions: runningIds.mapBy(id => {
        allowedRange: transactions.get(id).shard,
        snapshot: transactions.get(id).snapshot,
        commitRequest:
          if (logHasWriteOf(log.entries, id)) requestsSent.get(id) else NO_REQUEST,
      }),
      committedIds: committed,
      abortedIds: allIds.exclude(runningIds).exclude(committed),
    }
  }

  // Whether the last step was a change that the group makes without a client: a shard
  // arrives, or a ROUTE entry changes. A release, a split, or a merge is not here. It
  // changes no content, and only aborts transactions. isAllowedStoreStep allows that.
  def groupHasChangedItself: bool = {
    // The entry that was committed in this step. Places in the log start with 0, so the
    // old count is the place of this entry.
    val entry = log.entries[committedCountBefore]
    // A new shard gets the content that came for it, and no transaction used its keys.
    def receivesShard(groupBefore) = entry.shardsRemoved == Set() and
      entry.shardsAdded.exists(shard => and {
        noTransactionUsesRange(groupBefore, shard),
        asSimpleGroup ==
          groupAfterReceivingShard(groupBefore, shard, contentFromOtherGroup(shard)),
      })
    // A ROUTE entry changes. In the same step, a shard can be added or removed, because
    // the tree gets one more level or one less.
    val changesRouteEntry = keysInRange(ALL_KEYS).exists(key => {
      val afterRouteChange =
        groupAfterOwnWrite(stateBefore, batchThatPuts(changedRouteEntry(key)))
      or {
        receivesShard(afterRouteChange),
        entry.shardsAdded == Set() and asSimpleGroup == afterRouteChange,
      }
    })
    receivesShard(stateBefore) or (WITH_LEVEL_CHANGES and changesRouteEntry)
  }

  // ===== 5. THE PROMISES: true after every step =====

  // Each step is one that the simple group can make: a step of a transaction, or a change
  // that the group makes itself. So kalanjiyam.qnt can use group.qnt in place of this.
  val everyStepIsAGroupStep = or {
    isAllowedStoreStep(stateBefore, asSimpleGroup),
    log.committedCount > committedCountBefore and groupHasChangedItself,
  }

  // A transaction runs only while the group has its shard. kalanjiyam.qnt needs this:
  // once the group has released a shard, no transaction changes it.
  val transactionsRunOnlyInTheirShard = {
    val committedShards = shardsAfterEntries(committedEntries(log))
    asSimpleGroup.runningTransactions.keys().forall(id =>
      committedShards.contains(
        asSimpleGroup.runningTransactions.get(id).allowedRange))
  }

  // Each write in the log is the batch that its client has sent.
  val logHasWritesAsSent = log.entries.indices().forall(i => {
    val entry = log.entries[i]
    entry.transactionId == NO_TRANSACTION or
      entry.batch == requestsSent.get(entry.transactionId).batch
  })

  // A new leader aborts each older transaction whose write is not in the log: the client
  // has not sent it, or it got lost. The data is right without this too. But a client
  // must not wait for something that can never happen.
  val newLeaderAbortsOldTransactions =
    asSimpleGroup.runningTransactions.keys().forall(id => or {
      logHasWriteOf(log.entries, id),
      transactions.get(id).leaderTerm == log.leaderTerm,
    })

  // Each entry that changes the shards fits to the shards that the group has before it.
  // So no two shards share a key, a split or a merge keeps all keys, and nothing is
  // written to a key that is in no shard. So once the group has released a shard, it no
  // longer changes it.
  val shardsInLogFitTogether = log.entries.indices().forall(i => {
    val entry = log.entries[i]
    val shardsBefore = shardsAfterEntries(log.entries.slice(0, i))
    val remainingShards = shardsBefore.exclude(entry.shardsRemoved)
    def keysOf(shards) = shards.map(shard => keysInRange(shard)).flatten()
    val writtenKeys =
      keysOf(entry.batch.rangesToDelete).union(entry.batch.valuesToPut.keys())
    and {
      entry.shardsRemoved.subseteq(shardsBefore),
      // A new shard shares no key with a shard that stays.
      remainingShards.forall(shard => entry.shardsAdded.forall(newShard =>
        keysInRange(shard).intersect(keysInRange(newShard)) == Set())),
      // A split or a merge keeps all keys.
      or {
        entry.shardsRemoved == Set(),
        entry.shardsAdded == Set(),
        keysOf(entry.shardsRemoved) == keysOf(entry.shardsAdded),
      },
      writtenKeys.subseteq(keysOf(remainingShards.union(entry.shardsAdded))),
    }
  })

  val allPromisesHold = and {
    everyStepIsAGroupStep,
    transactionsRunOnlyInTheirShard,
    logHasWritesAsSent,
    newLeaderAbortsOldTransactions,
    shardsInLogFitTogether,
  }

  // ===== 6. THE STEPS THAT THE CHECKER TRIES =====

  // At the start, the group has all keys in one shard.
  action start = {
    val firstEntry = {
      transactionId: NO_TRANSACTION, batch: batchThatPuts(FIRST_CONTENT),
      shardsRemoved: Set(), shardsAdded: Set(ALL_KEYS),
    }
    all {
      log' = newLog([firstEntry]),
      transactions' = Map(),
      stateBefore' = newStore(FIRST_CONTENT),
      committedCountBefore' = 1,
      requestsSent' = Map(),
      shardChangesSoFar' = 0,
    }
  }

  // Each step is one of these: a client does something, the log changes, or the group
  // changes its shards.
  action step = all {
    stateBefore' = asSimpleGroup,
    committedCountBefore' = log.committedCount,
    any {
      all {
        someClientActs,
        shardChangesSoFar' = shardChangesSoFar,
      },
      all {
        logChanges,
        requestsSent' = requestsSent,
        shardChangesSoFar' = shardChangesSoFar,
      },
      all {
        shardChangesSoFar < MAX_SHARD_CHANGES,
        someShardChanges,
        requestsSent' = requestsSent,
        shardChangesSoFar' = shardChangesSoFar + 1,
      },
    },
  }

  action someClientActs = any {
    {
      // This also tries ids that are not new, to show that the leader refuses them.
      nondet id = 1.to(transactions.keys().size() + 1).oneOf()
      all {
        id <= CLIENT_COUNT,
        clientBeginsTransaction(id),
        requestsSent' = requestsSent,
      }
    },
    {
      nondet id = transactions.keys().oneOf()
      nondet request = possibleRequests(ALL_KEYS, VALUE_OF_CLIENT.get(id)).oneOf()
      any {
        all {
          clientSendsWrite(id, request),
          requestsSent' = requestsSent.put(id, request),
        },
        all { transactionEndsWithoutWrite(id), requestsSent' = requestsSent },
      }
    },
  }

  action logChanges = any {
    nextEntryCommits,
    all { log.leaderTerm <= MAX_NEW_LEADERS, newLeaderStarts },
  }

  // It tries every range of keys as a shard. The actions refuse those that do not fit.
  action someShardChanges = {
    nondet begin = keysInRange(ALL_KEYS).oneOf()
    nondet end = keysInRange(ALL_KEYS).map(key => key + 1).oneOf()
    nondet middleKey = keysInRange(ALL_KEYS).oneOf()
    val shard = { begin: begin, end: end }
    all {
      begin < end,
      any {
        groupReleasesShard(shard),
        groupReceivesShard(shard, contentFromOtherGroup(shard)),
        groupSplitsShard(shard, middleKey),
        groupMergesShards(
          { begin: begin, end: middleKey }, { begin: middleKey, end: end }),
        all { WITH_LEVEL_CHANGES, someLevelChanges(shard, middleKey) },
      },
    }
  }

  // The ROUTE entry of this key changes. If the key is not in the shard, the tree also
  // gets one more level or one less: the shard is added or removed, and the entry is in
  // another one. Any shard can stand for a higher one here, because the rules are the
  // same for all.
  action someLevelChanges(shard: KeyRange, key: Key): bool =
    if (rangeHasKey(shard, key)) groupUpdatesRouteEntries(changedRouteEntry(key))
    else any {
      groupAddsTreeLevel(shard, contentFromOtherGroup(shard), changedRouteEntry(key)),
      groupRemovesTreeLevel(shard, changedRouteEntry(key)),
    }
}

// ===== 7. THE PROOFS: each one goes through every case for its sizes =====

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
