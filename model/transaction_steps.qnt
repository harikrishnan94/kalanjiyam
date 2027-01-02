// TRANSACTION STEPS: what the checker tries with the transactions of one group.
//
// Only for the proofs. It has no promises. transaction_promises.qnt and
// transaction_refinement.qnt both use these steps, each to prove something else.
//
// The checker tries every order of steps for a few clients, keys, new leaders, and
// changes of the shards.
module transaction_steps {
  import pezhai.* from "./pezhai"
  import log.* from "./log"
  import store.* from "./store"
  import clients.* from "./clients"
  import transaction.* from "./transaction"

  // ===== 1. THE SIZES: each proof in the other two files sets them =====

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

  // Every range of keys. The checker tries each one as a shard.
  pure val ALL_RANGES: Set[KeyRange] =
    tuples(keysInRange(ALL_KEYS), keysInRange(ALL_KEYS))
      .map(((first, last)) => { begin: first, end: last + 1 })
      .filter(keyRange => keyRange.begin < keyRange.end)

  // The first entry of the log. It gives the group all keys in one shard.
  pure val FIRST_ENTRY = {
    transactionId: NO_TRANSACTION, batch: batchThatPuts(FIRST_CONTENT),
    shardsRemoved: Set(), shardsAdded: Set(ALL_KEYS),
  }

  // ===== 3. WHAT THE GROUP CAN BE ASKED TO DO WITH ITS SHARDS =====

  // Each of these stands for one action of transaction.qnt, and for its arguments.
  type ShardCall =
    | ReleaseShard(KeyRange)
    | ReceiveShard({ shard: KeyRange, content: KeyValues })
    | SplitShard({ shard: KeyRange, key: Key })
    | MergeShards({ first: KeyRange, second: KeyRange })
    | UpdateRoutes(KeyValues)
    | AddLevel({ shard: KeyRange, content: KeyValues, entriesAbove: KeyValues })
    | RemoveLevel({ shard: KeyRange, entriesAbove: KeyValues })

  // All calls that the checker tries. The group refuses those that do not fit.
  val shardCalls: Set[ShardCall] = {
    val rangesWithKeys = tuples(ALL_RANGES, keysInRange(ALL_KEYS))
    val neighbors = tuples(ALL_RANGES, ALL_RANGES)
      .filter(((first, second)) => first.end == second.begin)
    Set(
      ALL_RANGES.map(shard => ReleaseShard(shard)),
      ALL_RANGES.map(shard =>
        ReceiveShard({ shard: shard, content: contentFromOtherGroup(shard) })),
      rangesWithKeys.map(((shard, key)) => SplitShard({ shard: shard, key: key })),
      neighbors.map(((first, second)) => MergeShards({ first: first, second: second })),
    ).flatten()
  }

  // The same for ROUTE entries and levels of the tree. If a level comes or goes, the
  // entry that changes is in another shard. Any shard can stand for a higher one here,
  // because the rules are the same for all.
  val levelCalls: Set[ShardCall] = {
    val rangesWithOtherKeys = tuples(ALL_RANGES, keysInRange(ALL_KEYS))
      .filter(((shard, key)) => not(rangeHasKey(shard, key)))
    Set(
      keysInRange(ALL_KEYS).map(key => UpdateRoutes(changedRouteEntry(key))),
      rangesWithOtherKeys.map(((shard, key)) => AddLevel({
        shard: shard, content: contentFromOtherGroup(shard),
        entriesAbove: changedRouteEntry(key),
      })),
      rangesWithOtherKeys.map(((shard, key)) =>
        RemoveLevel({ shard: shard, entriesAbove: changedRouteEntry(key) })),
    ).flatten()
  }

  // ===== 4. WHAT THE PROOFS REMEMBER: the real group does not have these =====

  // The request that the client of each transaction has sent. It sends only one.
  var requestsSent: TransactionId -> CommitRequest
  // For each entry in the log that is not the write of a transaction: its place, and the
  // call that has made it.
  var callsInLog: int -> ShardCall
  // How often the group has changed its shards so far.
  var shardChangesSoFar: int

  // ===== 5. THE STEPS =====

  action groupStarts = all {
    log' = newLog([FIRST_ENTRY]),
    transactions' = Map(),
    requestsSent' = Map(),
    callsInLog' = Map(),
    shardChangesSoFar' = 0,
  }

  // One step: any one of these happens.
  action somethingHappens = any {
    {
      // This also tries ids that are not new, to show that the leader refuses them.
      nondet id = 1.to(transactions.keys().size() + 1).oneOf()
      nondet shard = ALL_RANGES.oneOf()
      transactionBegins(id, shard)
    },
    entryBecomesVisible,
    {
      nondet id = transactions.keys().oneOf()
      transactionEnds(id)
    },
    somethingElseHappens,
  }

  // Part of each step in which the proofs have nothing new to remember.
  action nothingToRemember = all {
    requestsSent' = requestsSent,
    callsInLog' = callsInLog,
    shardChangesSoFar' = shardChangesSoFar,
  }

  action transactionBegins(id: TransactionId, shard: KeyRange): bool = all {
    id <= CLIENT_COUNT,
    clientBeginsTransaction(id, shard),
    nothingToRemember,
  }

  // The call that has made this entry is finished now.
  action entryBecomesVisible = all { nextEntryBecomesVisible, nothingToRemember }

  // The client gives up, or the leader has not heard from it for too long.
  action transactionEnds(id: TransactionId): bool = all {
    transactionEndsWithoutWrite(id), nothingToRemember,
  }

  action somethingElseHappens = any {
    someClientSendsWrite,
    someShardChanges,
    all { nextEntryBecomesDurable, nothingToRemember },
    leaderChanges,
  }

  action someClientSendsWrite = {
    nondet id = transactions.keys().oneOf()
    nondet request = possibleRequests(ALL_KEYS, VALUE_OF_CLIENT.get(id)).oneOf()
    all {
      clientSendsWrite(id, request),
      requestsSent' = requestsSent.put(id, request),
      callsInLog' = callsInLog,
      shardChangesSoFar' = shardChangesSoFar,
    }
  }

  action someShardChanges = {
    nondet call =
      (if (WITH_LEVEL_CHANGES) shardCalls.union(levelCalls) else shardCalls).oneOf()
    all {
      shardChangesSoFar < MAX_SHARD_CHANGES,
      groupIsAsked(call),
      requestsSent' = requestsSent,
      callsInLog' = callsInLog.put(log.entries.length(), call),
      shardChangesSoFar' = shardChangesSoFar + 1,
    }
  }

  action groupIsAsked(call: ShardCall): bool = match call {
    | ReleaseShard(shard) => groupReleasesShard(shard)
    | ReceiveShard(c) => groupReceivesShard(c.shard, c.content)
    | SplitShard(c) => groupSplitsShard(c.shard, c.key)
    | MergeShards(c) => groupMergesShards(c.first, c.second)
    | UpdateRoutes(newEntries) => groupUpdatesRouteEntries(newEntries)
    | AddLevel(c) => groupAddsTreeLevel(c.shard, c.content, c.entriesAbove)
    | RemoveLevel(c) => groupRemovesTreeLevel(c.shard, c.entriesAbove)
  }

  // The entries that are not durable get lost, and so do their calls.
  action leaderChanges = all {
    log.leaderTerm <= MAX_NEW_LEADERS,
    newLeaderStarts,
    requestsSent' = requestsSent,
    callsInLog' = callsInLog.keys().filter(place => place < log.durableCount)
      .mapBy(place => callsInLog.get(place)),
    shardChangesSoFar' = shardChangesSoFar,
  }
}
