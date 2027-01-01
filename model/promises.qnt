// PROMISES: the whole system acts like one store, and every client gets an answer.
//
// Proof for kalanjiyam.qnt. It shows that each step there is a step of the simple store
// in store.qnt. store_promises.qnt proves what a client can rely on in that store. So all
// of it is also true for the whole system.
//
// HOW THE PROOF WORKS
//
// The checker starts with one shard in group 1. Then it tries every order of all steps:
// clients begin and commit, groups abort, and shards move, split, and merge. After each
// step, it looks at all groups together as if they were one store (asSimpleStore), and
// compares this with the store one step before (stateBefore):
//
//   kalanjiyam.qnt    state  -- one step -->  next state
//                       |                         |
//   store.qnt       stateBefore  -- one step, or none? -->  asSimpleStore
//
// The sizes of the proofs are at the end.
module promises {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import clients.* from "./clients"
  import group.* from "./group"
  import owners.* from "./owners"
  import kalanjiyam.* from "./kalanjiyam"

  // ===== 1. THE SIZES: each proof at the end sets them =====

  // How many clients there are. Each one has one transaction. A client with two is the
  // same as two clients.
  const CLIENT_COUNT: int
  // All keys of the store.
  const ALL_KEYS: KeyRange
  // How many groups there are.
  const GROUP_COUNT: int
  // The keys that each client can want.
  const WANTED_KEYS: TransactionId -> Set[Key]

  // The content at the start: each key has the value "first".
  pure val FIRST_CONTENT = keysInRange(ALL_KEYS).mapBy(_ => "first")

  // ===== 2. WHAT THE PROOF REMEMBERS =====

  // What all groups together looked like one step before.
  var stateBefore: Store

  // The request that a client has sent in the last step. The id is 0 if the last step was
  // another one.
  var lastRequestSent: { id: TransactionId, request: CommitRequest }
  pure val NOTHING_SENT = { id: 0, request: NO_REQUEST }

  // ===== 3. HOW THE SYSTEM LOOKS FROM OUTSIDE =====

  // All groups together, seen as the one simple store.
  def asSimpleStore: Store = {
    val allGroups = groups.keys().map(groupId => groups.get(groupId))
    // The content of each shard, from the group that has it now.
    val shardContents = owners.keys().map(shard => {
      val group = groups.get(owners.get(shard).currentGroup)
      contentInRange(group.content, shard)
    })
    {
      content: mergeContents(shardContents),
      // Goes through all groups, and collects their running transactions in one map.
      runningTransactions: allGroups.fold(Map(), (merged, group) =>
        mergeMaps(merged, group.runningTransactions)),
      committedIds: allGroups.map(group => group.committedIds).flatten(),
      abortedIds: allGroups.map(group => group.abortedIds).flatten(),
    }
  }

  // ===== 4. THE PROMISES: true in every state =====

  // No write gets lost or comes back, and no client can tell that there are shards.
  val everyStepIsAStoreStep = isAllowedStoreStep(stateBefore, asSimpleStore)

  // So there is always exactly one place to look for a key.
  val everyKeyIsInExactlyOneShard = keysInRange(ALL_KEYS).forall(key =>
    owners.keys().filter(shard => rangeHasKey(shard, key)).size() == 1)

  // While a shard is on its way, neither of its two groups has a transaction on it. So
  // its content stays as it is, and the new group can take its time to copy it.
  val noTransactionUsesMovingShard = {
    val movingShards = owners.keys().exclude(shardsInService(owners))
    movingShards.forall(shard => {
      val bothGroups = Set(owners.get(shard).currentGroup, owners.get(shard).nextGroup)
      bothGroups.forall(groupId => noTransactionUsesRange(groups.get(groupId), shard))
    })
  }

  // The group gets what the client has sent, and nothing else. everyStepIsAStoreStep
  // shows that this stays so until the transaction commits.
  val requestsArriveAsSent = {
    val id = lastRequestSent.id
    id == 0 or asSimpleStore.runningTransactions.get(id).commitRequest ==
      lastRequestSent.request
  }

  // A client can always learn the status of its transaction, and the answer is right.
  val statusIsRight = groupOfTransaction.keys().forall(id => {
    val isRunning = asSimpleStore.runningTransactions.keys().contains(id)
    val isCommitted = asSimpleStore.committedIds.contains(id)
    val isAborted = asSimpleStore.abortedIds.contains(id)
    and {
      (statusOf(id) == Running) == isRunning,
      (statusOf(id) == Committed) == isCommitted,
      (statusOf(id) == Aborted) == isAborted,
    }
  })

  // isAllowedOwnersStep in owners.qnt is right for each of the four steps: it says yes if
  // the step is possible now, and no if it is not. This does not try it with other
  // tables. tree_promises.qnt relies on this check.
  val ownersStepCheckIsExact = {
    // The check says yes exactly if the step is possible, or if it changes nothing.
    def checkIsRightFor(newOwners, isPossible) =
      isAllowedOwnersStep(owners, newOwners) == (newOwners == owners or isPossible)
    owners.keys().forall(shard => and {
      checkIsRightFor(ownersAfterReceive(owners, shard), canReceiveShard(owners, shard)),
      groups.keys().forall(newGroup => checkIsRightFor(
        ownersAfterRelease(owners, shard, newGroup),
        canReleaseShard(owners, shard, newGroup))),
      keysInRange(shard).forall(key => checkIsRightFor(
        ownersAfterSplit(owners, shard, key), canSplitShard(owners, shard, key))),
      owners.keys().exclude(Set(shard)).forall(second => checkIsRightFor(
        ownersAfterMerge(owners, shard, second), canMergeShards(owners, shard, second))),
    })
  }

  val allPromisesHold = and {
    everyStepIsAStoreStep, everyKeyIsInExactlyOneShard, noTransactionUsesMovingShard,
    requestsArriveAsSent, statusIsRight, ownersStepCheckIsExact,
  }

  // ===== 5. THE PROMISE ABOUT THE END: no client waits forever =====

  // Every client can begin its transaction at some time, and then it gets an answer: the
  // transaction commits or aborts. Or it can only abort, because something that it
  // depends on has changed. Meanwhile, the shards can move, split, and merge all the
  // time.
  //
  // This takes as true that each client begins, and asks to commit at some time. It also
  // takes as true that each move ends, as tree_promises.qnt and messages_promises.qnt
  // show. It does not take as true that anything aborts. So a store that could commit,
  // but waits for a timeout, does not pass. A transaction that can only abort counts as
  // answered, because the real group aborts it at once.
  //
  // strongFair(a, variables) means: if step a is possible again and again, and changes
  // one of these variables, then it happens at some time. Without this, the checker could
  // let a client or a shard wait forever.
  temporal everyClientGetsAnAnswer = and {
    strongFair(all { rememberStateBefore, nextClientBegins },
      (owners, groups, groupOfTransaction)),
    keysInRange(ALL_KEYS).forall(key =>
      strongFair(all { rememberStateBefore, movingShardArrives(key) },
        (owners, groups, groupOfTransaction))),
    1.to(CLIENT_COUNT).forall(id =>
      strongFair(transactionGoesOn(id), (owners, groups, groupOfTransaction))),
  } implies 1.to(CLIENT_COUNT).forall(id => eventually(and {
    groupOfTransaction.keys().contains(id),
    statusOf(id) != Running or canOnlyAbort(id),
  }))

  // The client has asked to commit, but a watched range has changed.
  def canOnlyAbort(id: TransactionId): bool = {
    val request = asSimpleStore.runningTransactions.get(id).commitRequest
    request != NO_REQUEST and not(canCommit(asSimpleStore, id))
  }

  // ===== 6. THE STEPS THAT THE CHECKER TRIES =====

  // The first group has all keys in one shard. Every other start comes from this one.
  action start = all {
    owners' = Map(ALL_KEYS -> { currentGroup: 1, nextGroup: 1 }),
    groups' = 1.to(GROUP_COUNT).mapBy(groupId =>
      newStore(if (groupId == 1) FIRST_CONTENT else Map())),
    groupOfTransaction' = Map(),
    stateBefore' = newStore(FIRST_CONTENT),
    lastRequestSent' = NOTHING_SENT,
  }

  // One step: any one of these happens.
  action step = any {
    {
      nondet id = groupOfTransaction.keys().oneOf()
      transactionGoesOn(id)
    },
    all {
      rememberStateBefore,
      any {
        nextClientBegins,
        {
          nondet id = groupOfTransaction.keys().oneOf()
          groupAbortsTransaction(id)
        },
        {
          nondet key = keysInRange(ALL_KEYS).oneOf()
          movingShardArrives(key)
        },
        shardChanges,
      },
    },
  }

  // Part of each step in which no client sends a request.
  action rememberStateBefore =
    all { stateBefore' = asSimpleStore, lastRequestSent' = NOTHING_SENT }

  // Which client begins first makes no difference. So they begin in their order.
  action nextClientBegins = {
    val id = groupOfTransaction.keys().size() + 1
    all {
      id <= CLIENT_COUNT,
      {
        nondet key = WANTED_KEYS.get(id).oneOf()
        clientBeginsTransaction(id, key)
      },
    }
  }

  // The client asks to commit, or the group commits its transaction.
  action transactionGoesOn(id: TransactionId): bool = all {
    groupOfTransaction.keys().contains(id),
    statusOf(id) == Running,
    stateBefore' = asSimpleStore,
    any {
      {
        nondet request = possibleRequests(ALL_KEYS, VALUE_OF_CLIENT.get(id)).oneOf()
        all {
          clientRequestsCommit(id, request),
          lastRequestSent' = { id: id, request: request },
        }
      },
      all { groupCommitsTransaction(id), lastRequestSent' = NOTHING_SENT },
    },
  }

  // The new group receives the shard with this key, if the shard is on its way.
  action movingShardArrives(key: Key): bool = {
    nondet shard = owners.keys().filter(candidate => rangeHasKey(candidate, key)).oneOf()
    newGroupReceivesShard(shard)
  }

  // A shard starts to move, splits, or merges.
  action shardChanges = {
    nondet shard = owners.keys().oneOf()
    any {
      {
        nondet newGroup = groups.keys().oneOf()
        oldGroupReleasesShard(shard, newGroup)
      },
      {
        nondet key = keysInRange(shard).oneOf()
        groupSplitsShard(shard, key)
      },
      {
        nondet second = owners.keys().oneOf()
        groupMergesShards(shard, second)
      },
    }
  }
}

// ===== 7. THE PROOFS: each one goes through every case for its sizes =====

// 4 clients on one shard that moves between 3 groups.
module promises_clients {
  import promises(
    CLIENT_COUNT = 4, ALL_KEYS = { begin: 1, end: 2 }, GROUP_COUNT = 3,
    WANTED_KEYS = 1.to(4).mapBy(_ => Set(1))).*
}

// 3 clients on one shard that moves between 4 groups.
module promises_groups {
  import promises(
    CLIENT_COUNT = 3, ALL_KEYS = { begin: 1, end: 2 }, GROUP_COUNT = 4,
    WANTED_KEYS = 1.to(3).mapBy(_ => Set(1))).*
}

// 2 clients on 2 keys, in one or two shards that move between 3 groups.
module promises_splits {
  import promises(
    CLIENT_COUNT = 2, ALL_KEYS = { begin: 1, end: 3 }, GROUP_COUNT = 3,
    WANTED_KEYS = 1.to(2).mapBy(_ => 1.to(2))).*
}

// 1 client on 3 keys, in up to three shards that move between 2 groups. With fewer keys,
// there is never a shard between two others.
module promises_merges {
  import promises(
    CLIENT_COUNT = 1, ALL_KEYS = { begin: 1, end: 4 }, GROUP_COUNT = 2,
    WANTED_KEYS = Map(1 -> 1.to(3))).*
}

// 1 client on 4 keys, in up to 4 shards that move between 2 groups.
module promises_shards {
  import promises(
    CLIENT_COUNT = 1, ALL_KEYS = { begin: 1, end: 5 }, GROUP_COUNT = 2,
    WANTED_KEYS = Map(1 -> 1.to(4))).*
}

// 2 clients on 2 keys, in one or two shards that move between 2 groups. Only this one
// shows that every client gets an answer.
module promises_answers {
  import promises(
    CLIENT_COUNT = 2, ALL_KEYS = { begin: 1, end: 3 }, GROUP_COUNT = 2,
    WANTED_KEYS = Map(1 -> Set(2), 2 -> Set(1))).*
}

// 2 clients on 3 keys, in up to three shards of one group. So a client can go on beside
// two shards that merge.
module promises_beside {
  import promises(
    CLIENT_COUNT = 2, ALL_KEYS = { begin: 1, end: 4 }, GROUP_COUNT = 1,
    WANTED_KEYS = 1.to(2).mapBy(_ => 1.to(3))).*
}
