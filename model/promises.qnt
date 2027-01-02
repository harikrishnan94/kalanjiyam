// PROMISES: the whole system acts like one store, and every client gets an answer.
//
// Proof for kalanjiyam.qnt. It shows that the cluster keeps the contract in store.qnt.
// store_promises.qnt proves what a client can rely on in that store. So all of it is also
// true for the whole system.
//
// HOW THE PROOF WORKS
//
// The checker runs the cluster and one simple store side by side. Both get the same calls
// from the clients. After each step, all groups together must look like the one store:
//
//   kalanjiyam.qnt    1 begins    2 begins    shard of 1 moves    2 commits
//                        |           |               |                |
//   store.qnt         1 begins    2 begins       1 aborts         2 commits
//
// The simple store has no shards. So when a shard moves, splits, or merges, all that it
// does is to abort the transactions on this shard. Its contract allows this at any time.
//
// The cluster starts with one shard in group 1. Then the checker tries every order of all
// steps: clients begin and commit, groups abort, and shards move, split, and merge.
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

  // ===== 2. THE SIMPLE STORE THAT RUNS BESIDE THE CLUSTER =====

  var simpleStore: Store

  // ===== 3. HOW THE CLUSTER LOOKS FROM OUTSIDE =====

  // All groups together, seen as one store. Each group has only the content of its
  // shards, and contentOnItsWay has the rest.
  def clusterFromOutside: Store = {
    val stores = groups.keys().map(groupId => groups.get(groupId).store)
    val shardsOnTheirWay = contentOnItsWay.keys()
    {
      content: mergeContents(stores.map(each => each.content)
        .union(shardsOnTheirWay.map(shard => contentOnItsWay.get(shard)))),
      // Goes through all groups, and collects their running transactions in one map.
      runningTransactions: stores.fold(Map(), (merged, each) =>
        mergeMaps(merged, each.runningTransactions)),
      committedIds: stores.map(each => each.committedIds).flatten(),
      abortedIds: stores.map(each => each.abortedIds).flatten(),
    }
  }

  // ===== 4. THE CORE PROMISES: true in every state =====

  // The labels are in README.md.

  // Core promises b3, b8, and b11:
  // No client can tell the cluster from one store, also while shards move, split, and
  // merge. So no write gets lost or comes back, and no transaction sees a record twice or
  // misses one. store_promises.qnt says what the one store promises.
  val looksLikeOneStore = clusterFromOutside == simpleStore

  // Core promise b1:
  // The table of the owners is right: each group has the shards that the table says, and
  // no others. A shard on its way is in no group, and its content waits for the new one.
  val groupsHaveTheirShards = and {
    groups.keys().forall(groupId =>
      groups.get(groupId).shards ==
        shardsInService(owners).filter(shard => owners.get(shard).group == groupId)),
    contentOnItsWay.keys() == owners.keys().exclude(shardsInService(owners)),
  }

  // Core promise a3:
  // A client can always learn the status of its transaction, and the answer is right.
  val statusIsRight =
    groupOfTransaction.keys().forall(id => statusOf(id) == statusIn(simpleStore, id))

  val allPromisesHold = and { looksLikeOneStore, groupsHaveTheirShards, statusIsRight }

  // ===== 5. CORE PROMISE a2, ABOUT A WHOLE RUN: no client waits forever =====

  // Every client can begin its transaction at some time, and then it gets an answer: the
  // transaction is committed or aborted. Meanwhile, the shards can move, split, and merge
  // all the time.
  //
  // This takes as true that each client begins, and asks to commit at some time, and that
  // a group then finishes the call. The checker picks what the client asks for. So this
  // does not show that a group finishes every kind of request.
  //
  // It also takes as true that each move ends, as tree_promises.qnt and
  // messages_promises.qnt show. This includes the moves of the shards above, which can
  // hold up a caller too. It does not take as true that anything aborts without a call.
  //
  // strongFair(a, variables) means: if step a is possible again and again, and changes
  // one of these variables, then it happens at some time. Without this, the checker could
  // let a client or a shard wait forever.
  temporal everyClientGetsAnAnswer = and {
    strongFair(nextClientBegins, (owners, groups, groupOfTransaction)),
    keysInRange(ALL_KEYS).forall(key =>
      strongFair(movingShardArrives(key), (owners, groups, groupOfTransaction))),
    1.to(CLIENT_COUNT).forall(id =>
      strongFair(clientCommits(id), (owners, groups, groupOfTransaction))),
  } implies 1.to(CLIENT_COUNT).forall(id => eventually(and {
    groupOfTransaction.keys().contains(id),
    statusOf(id) != Running,
  }))

  // ===== 6. THE STEPS: the cluster and the store side by side =====

  // The first group has all keys in one shard. Every other start comes from this one.
  action start = all {
    owners' = Map(ALL_KEYS -> { group: 1, isOnItsWay: false }),
    groups' = 1.to(GROUP_COUNT).mapBy(groupId =>
      if (groupId == 1) { shards: Set(ALL_KEYS), store: newStore(FIRST_CONTENT) }
      else { shards: Set(), store: newStore(Map()) }),
    contentOnItsWay' = Map(),
    groupOfTransaction' = Map(),
    simpleStore' = newStore(FIRST_CONTENT),
  }

  // One step: any one of these happens.
  action step = any {
    nextClientBegins,
    {
      nondet id = groupOfTransaction.keys().oneOf()
      any {
        clientCommits(id),
        all {
          groupAbortsTransaction(id),
          simpleStore' = storeAfterAbort(simpleStore, Set(id)),
        },
      }
    },
    {
      nondet key = keysInRange(ALL_KEYS).oneOf()
      movingShardArrives(key)
    },
    shardChanges,
  }

  // Which client begins first makes no difference. So they begin in their order. This
  // also tries ids that are not new, to show that nobody can use an id twice.
  action nextClientBegins = {
    nondet id = 1.to(groupOfTransaction.keys().size() + 1).oneOf()
    all {
      id <= CLIENT_COUNT,
      {
        nondet key = WANTED_KEYS.get(id).oneOf()
        nondet shard = owners.keys().filter(each => rangeHasKey(each, key)).oneOf()
        all {
          clientBeginsTransaction(id, key),
          simpleStore' = storeAfterBegin(simpleStore, id, shard),
        }
      },
    }
  }

  action clientCommits(id: TransactionId): bool = {
    nondet request = possibleRequests(ALL_KEYS, VALUE_OF_CLIENT.get(id)).oneOf()
    all {
      groupOfTransaction.keys().contains(id),
      clientCommitsTransaction(id, request),
      simpleStore' = storeAfterCommit(simpleStore, id, request),
    }
  }

  // The new group receives the shard with this key, if the shard is on its way.
  action movingShardArrives(key: Key): bool = {
    nondet shard = owners.keys().filter(candidate => rangeHasKey(candidate, key)).oneOf()
    all { newGroupReceivesShard(shard), simpleStore' = simpleStore }
  }

  // A shard starts to move, splits, or merges.
  action shardChanges = {
    nondet shard = owners.keys().oneOf()
    nondet second = owners.keys().oneOf()
    any {
      {
        nondet newGroup = groups.keys().oneOf()
        all { oldGroupReleasesShard(shard, newGroup), storeAbortsAllOn(Set(shard)) }
      },
      {
        nondet key = keysInRange(shard).oneOf()
        all { groupSplitsShard(shard, key), storeAbortsAllOn(Set(shard)) }
      },
      all { groupMergesShards(shard, second), storeAbortsAllOn(Set(shard, second)) },
    }
  }

  // The simple store aborts all transactions on these shards.
  action storeAbortsAllOn(shards: Set[KeyRange]): bool = {
    val running = simpleStore.runningTransactions
    simpleStore' = storeAfterAbort(simpleStore,
      running.keys().filter(id => shards.contains(running.get(id).allowedRange)))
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
