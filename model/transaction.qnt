// TRANSACTION: how one process group runs transactions on its log.
//
// Real model. Two proofs are about it. transaction_promises.qnt proves seven promises for
// its transactions. transaction_refinement.qnt proves that it keeps the contract in
// group.qnt. The log in it is the simple one in log.qnt. So there are no processes and no
// replicas here.
//
// THE STORY
//
// A client reads and writes the keys of one shard in one transaction. The leader of the
// group keeps the transaction in its memory. Only the write goes into the log:
//
//   client                        leader                       log
//   begins transaction 7          keeps its snapshot           [A, B]
//   sends the write of 7          checks the watched ranges    [A, B, write of 7]
//                                 waits for a majority
//   learns that 7 is committed    the entry is visible         [A, B, write of 7]
//
// A write goes through four steps. Each one is atomic: it happens for the whole write at
// one moment. The leader can fail between any two of them.
//
//   1. in the log    clientSendsWrite. Nobody else sees the write. If the leader fails
//                    now, the write can get lost, and then the transaction is aborted.
//   2. durable       nextEntryBecomesDurable. A majority has the write on disk, and maybe
//                    nobody has noticed it. From now on, it never gets lost.
//   3. visible       nextEntryBecomesVisible. The leader has heard from a majority. Every
//                    transaction that begins from now on sees the whole write.
//   4. answered      The client hears that the transaction is committed. This is only a
//                    question about the state: isCommitted. It can come at any time after
//                    step 3, or never, if the message gets lost. Then the client asks.
//
// A new leader does not know the transactions of the last one, so they abort. But if the
// log still has the write, then the transaction commits. If the write was durable, this
// is always so.
//
// The group also changes its shards: it releases, receives, splits, and merges them.
// These changes are entries of the same log. So each one has a clear place between the
// writes, and it goes through the same steps. It happens when its entry is visible. Other
// groups learn of it only then. The leader checks everything against its whole log, also
// against the entries that are not visible yet.
//
// Before the leader begins a transaction or tells a status, it must ask a majority
// whether it is still the leader. A new leader must also make all durable entries visible
// first, because it does not know which ones the last leader has made visible. No leader
// needs to ask before it adds an entry, because the entry of an old leader gets lost.
//
// SHARDS HIGHER IN THE TREE
//
// The group can have shards on all levels of the tree. A higher shard has ROUTE entries
// in place of records, and only the group writes them. When the group adds or removes a
// level, a shard is added or removed in the same step in which entries of other shards
// change. For this file, a higher shard is one more shard.
//
// A leaf shard and a higher shard can be for the same keys of clients. But in this file,
// no two shards share a key. So each key that a real group stores must start with the
// level of its shard: for example (leaf, 5) for a record, and (level 1, 5) for a ROUTE
// entry. No proof here can notice if an implementation does not do this.
//
// TAKEN AS TRUE (messages.qnt is about these three):
//
// - The group that releases a shard knows which group gets it.
// - A shard arrives here only once for each move.
// - Its content is what the last group had when it released the shard.
//
// A member change waits in the same log. raft.qnt shows that it never happens during a
// shard move. Nothing else here depends on the processes.
//
// ONLY IN THE MODEL
//
// The leader keeps a whole snapshot for each transaction. An implementation can compare
// versions in place of them, and sometimes abort a transaction without need. It can also
// remove old entries from the log, but it must keep the ids of the committed
// transactions. If it has lost some of these, it must answer "I do not know", and not
// "aborted". A group must not end while a client can still ask it for a status.
//
// NOT IN THE MODEL YET
//
// A transaction that uses more than one shard. The rules here are not enough for it, so
// an implementation must refuse it.
module transaction {
  import pezhai.* from "./pezhai"
  import log.* from "./log"
  import store.* from "./store"

  // ===== 1. WHAT THE DATA LOOKS LIKE =====

  // One entry of the log: the write of a transaction, or a change by the group itself.
  type LogEntry = {
    // The transaction whose write this is, or NO_TRANSACTION for a change by the group.
    transactionId: TransactionId,
    batch: WriteBatch,
    // The shards that the group no longer serves after this entry, and the new ones.
    shardsRemoved: Set[KeyRange],
    shardsAdded: Set[KeyRange],
  }
  pure val NO_TRANSACTION = 0

  // What the model keeps about a transaction. A real leader has this only in its memory.
  type KnownTransaction = {
    // The term of the leader that has begun it.
    leaderTerm: int,
    shard: KeyRange,
    // The content of the shard when the transaction began. All its reads see this.
    snapshot: KeyValues,
    // True until the client sends its write, the transaction ends, or its shard changes.
    // A new leader does not change this. So isRunning also compares the term.
    canStillWrite: bool,
  }

  // ===== 2. THE STATE: everything that can change =====

  var log: Log[LogEntry]

  // Every transaction that ever began here, also those of older leaders. A real leader
  // knows only the ones with its own term. The model keeps the others to say what became
  // of them, see isRunning.
  var transactions: TransactionId -> KnownTransaction

  // ===== 3. QUESTIONS ABOUT THE STATE: these change nothing =====

  // --- What the log says ---

  // The content of the group after all these entries.
  pure def contentAfterEntries(entries: List[LogEntry]): KeyValues =
    // Starts with no content, and writes the batch of one entry after the other.
    entries.foldl(Map(), (content, entry) => contentAfterBatch(content, entry.batch))

  // The shards that the group has after all these entries.
  pure def shardsAfterEntries(entries: List[LogEntry]): Set[KeyRange] =
    // Starts with no shards, and then goes through the entries: each one removes some
    // shards and adds some.
    entries.foldl(Set(), (shards, entry) =>
      shards.exclude(entry.shardsRemoved).union(entry.shardsAdded))

  pure def logHasWriteOf(entries: List[LogEntry], id: TransactionId): bool =
    entries.indices().exists(i => entries[i].transactionId == id)

  // --- Shards ---

  // The group has this shard, and no change of it waits in the log. While a change waits
  // to get visible, no transaction can begin on the shard, and the shard cannot be
  // removed.
  def isShardInService(shard: KeyRange): bool = and {
    shardsAfterEntries(visibleEntries(log)).contains(shard),
    shardsAfterEntries(log.entries).contains(shard),
  }

  // Whether no other shard here has a key of this one. A shard whose removal still waits
  // in the log counts too. If not, a shard could leave and come back while both entries
  // wait, and isShardInService would say that it never left.
  def canAddShard(newShard: KeyRange): bool = {
    val presentShards =
      shardsAfterEntries(log.entries).union(shardsAfterEntries(visibleEntries(log)))
    presentShards.forall(shard =>
      keysInRange(shard).intersect(keysInRange(newShard)) == Set())
  }

  // --- The status of a transaction, as the leader tells it to a client ---

  // Its write is visible. If a transaction is not committed and not running, it is
  // aborted.
  def isCommitted(id: TransactionId): bool =
    logHasWriteOf(visibleEntries(log), id)

  // It can still commit, because its write waits in the log, or the client can still send
  // it. Only the leader that has begun the transaction takes this write. A durable write
  // that is not visible yet waits too: its client hears nothing until it is visible.
  def isRunning(id: TransactionId): bool = {
    val transaction = transactions.get(id)
    val itsLeaderStillLeads = transaction.leaderTerm == log.leaderTerm
    and {
      not(isCommitted(id)),
      or {
        logHasWriteOf(log.entries, id),
        transaction.canStillWrite and itsLeaderStillLeads,
      },
    }
  }

  // ===== 4. WHAT CAN HAPPEN: each action is one step =====

  // --- What clients do ---

  // WHO    a client, at the leader of the group
  // WHAT   begins a transaction on this shard, and the leader keeps its snapshot
  // WHEN   the shard is in service, and the id is new
  // NOTE   This reads the log. So the leader must first ask a majority whether it still
  //        leads, see canReadLog in log.qnt.
  //        The snapshot has all visible writes, and no others. The others can get lost,
  //        or the leader does not know yet that they are durable. The id must be new for
  //        the whole life of the group. A new leader does not know the ids of older
  //        leaders. So a real id can have the term and a counter in it. It can also have
  //        the group, because the client must ask this group for the status.
  action clientBeginsTransaction(id: TransactionId, shard: KeyRange): bool = all {
    not(transactions.keys().contains(id)),
    isShardInService(shard),
    transactions' = transactions.put(id, {
      leaderTerm: log.leaderTerm,
      shard: shard,
      snapshot: contentInRange(contentAfterEntries(visibleEntries(log)), shard),
      canStillWrite: true,
    }),
    log' = log,
  }

  // WHO    a client, at the leader that has begun its transaction
  // WHAT   sends its write. If no watched range has changed, the leader adds the write to
  //        its log. If one has changed, the transaction is aborted.
  // WHEN   the request uses only keys of the shard. This happens only once, so a message
  //        that comes twice changes nothing.
  // NOTE   Every other leader refuses. The leader checks the write and adds it to its log
  //        in one step. Here the write is checked against the newest log. The log of an
  //        old leader can differ from it, but then the write gets lost in any case.
  action clientSendsWrite(id: TransactionId, request: CommitRequest): bool = {
    val transaction = transactions.get(id)
    val newestContent = contentAfterEntries(log.entries)
    val watchedRangesAreUnchanged = request.watchedRanges.forall(watchedRange =>
      rangeIsUnchanged(watchedRange, transaction.snapshot, newestContent))
    val writeEntry = {
      transactionId: id, batch: request.batch, shardsRemoved: Set(), shardsAdded: Set()
    }
    all {
      transaction.canStillWrite,
      requestStaysInRange(request, transaction.shard),
      transactions' = transactions.set(id, { ...transaction, canStillWrite: false }),
      log' =
        if (watchedRangesAreUnchanged)
          logAfterAppend(log, transaction.leaderTerm, writeEntry)
        else log,
    }
  }

  // WHO    the client that gives up, or the leader if it has not heard from the client
  //        for too long
  // WHAT   ends the transaction, so that it can no longer write
  action transactionEndsWithoutWrite(id: TransactionId): bool = {
    val transaction = transactions.get(id)
    all {
      transaction.canStillWrite,
      transactions' = transactions.set(id, { ...transaction, canStillWrite: false }),
      log' = log,
    }
  }

  // --- How the group changes its shards ---

  // This is the common part of all the actions below it.
  //
  // WHO    the leader
  // WHAT   adds one entry to its log that removes shards, adds shards, and writes a batch
  // WHEN   the removed shards are in service, and the batch puts only keys of shards that
  //        the group has after this entry
  // NOTE   The transactions on a removed shard can no longer write. Writes that already
  //        wait in the log come before this entry, so they can still commit.
  action groupChangesShards(
    batch: WriteBatch, removedShards: Set[KeyRange], addedShards: Set[KeyRange]
  ): bool = {
    val shardsAfterwards =
      shardsAfterEntries(log.entries).exclude(removedShards).union(addedShards)
    val changeEntry = {
      transactionId: NO_TRANSACTION, batch: batch,
      shardsRemoved: removedShards, shardsAdded: addedShards,
    }
    all {
      removedShards.forall(shard => isShardInService(shard)),
      batch.valuesToPut.keys().forall(key =>
        shardsAfterwards.exists(shard => rangeHasKey(shard, key))),
      transactions' = transactions.keys().mapBy(id => {
        val transaction = transactions.get(id)
        if (removedShards.contains(transaction.shard))
          { ...transaction, canStillWrite: false }
        else transaction
      }),
      log' = logAfterAppend(log, log.leaderTerm, changeEntry),
    }
  }

  // WHAT   The group stops serving the shard, so that another group can get it.
  action groupReleasesShard(shard: KeyRange): bool =
    groupChangesShards(EMPTY_BATCH, Set(shard), Set())

  // WHAT   The group gets the shard, with the content of the group that had it before.
  // NOTE   This group can still have older content of the shard from an earlier time,
  //        with keys that are gone now. So it deletes the whole range first.
  action groupReceivesShard(shard: KeyRange, shardContent: KeyValues): bool = all {
    canAddShard(shard),
    groupChangesShards(
      { rangesToDelete: Set(shard), valuesToPut: shardContent }, Set(), Set(shard)),
  }

  // WHAT   One shard becomes two. The second one starts with this key.
  action groupSplitsShard(shard: KeyRange, key: Key): bool = {
    val firstPart = { begin: shard.begin, end: key }
    val secondPart = { begin: key, end: shard.end }
    all {
      shard.begin < key and key < shard.end,
      groupChangesShards(EMPTY_BATCH, Set(shard), Set(firstPart, secondPart)),
    }
  }

  // WHAT   Two shards, side by side, become one.
  action groupMergesShards(first: KeyRange, second: KeyRange): bool = {
    val mergedShard = { begin: first.begin, end: second.end }
    all {
      first.end == second.begin,
      groupChangesShards(EMPTY_BATCH, Set(first, second), Set(mergedShard)),
    }
  }

  // --- How the group changes the ROUTE entries in its higher shards ---

  // WHAT   The group writes new ROUTE entries. They can be in more than one shard.
  action groupUpdatesRouteEntries(newEntries: KeyValues): bool =
    groupChangesShards(batchThatPuts(newEntries), Set(), Set())

  // WHAT   The tree gets one more level for some keys. The new shard gets its entries
  //        from the shards above it, and those get new entries that lead to the new
  //        shard. All of this is one step.
  action groupAddsTreeLevel(
    newShard: KeyRange, entriesInNewShard: KeyValues, newEntriesAbove: KeyValues
  ): bool = {
    val allNewEntries = mergeMaps(entriesInNewShard, newEntriesAbove)
    all {
      canAddShard(newShard),
      groupChangesShards(
        { rangesToDelete: Set(newShard), valuesToPut: allNewEntries },
        Set(), Set(newShard)),
    }
  }

  // WHAT   The tree gets one level less for some keys. The entries of the shard go back
  //        to the shards above it, in the same step.
  action groupRemovesTreeLevel(shard: KeyRange, newEntriesAbove: KeyValues): bool =
    groupChangesShards(batchThatPuts(newEntriesAbove), Set(shard), Set())

  // --- What happens to the log ---

  // In a real group, several entries can get durable or visible at once, also in the same
  // step in which a new leader comes. This is the same as some of these three steps in a
  // row.

  // WHAT   A majority has the next entry on disk, so it is durable now.
  // NOTE   Nobody needs to notice this, so nothing else changes.
  action nextEntryBecomesDurable = {
    val newCount = log.durableCount + 1
    all {
      canBeDurableUpTo(log, newCount),
      log' = logAfterDurableUpTo(log, newCount),
      transactions' = transactions,
    }
  }

  // WHO    the leader
  // WHAT   makes the next entry visible. If it is a write, its transaction is committed.
  // WHEN   the entry is durable, and the leader has heard this from a majority
  action nextEntryBecomesVisible = {
    val newCount = log.visibleCount + 1
    all {
      canBeVisibleUpTo(log, newCount),
      log' = logAfterVisibleUpTo(log, newCount),
      transactions' = transactions,
    }
  }

  // WHAT   A new leader comes. All entries that are not durable are lost.
  // NOTE   The new leader has every durable entry, also those that the last leader has
  //        not noticed. It makes them visible with the step above. A real one does this
  //        before its first answer. Here it can also begin transactions earlier, and even
  //        then all promises hold.
  action newLeaderStarts = all {
    log' = logAfterLeaderChange(log),
    transactions' = transactions,
  }
}
