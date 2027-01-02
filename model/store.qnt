// STORE: what a client sees.
//
// Simple model. It is the contract of Kalanjiyam with its clients. For each call, it says
// what must be true before, and what is true after. It does not say how this is done.
// store_promises.qnt proves what a client can rely on here. promises.qnt proves that the
// whole cluster in kalanjiyam.qnt keeps this contract.
//
// THE STORY
//
// For a client, Kalanjiyam is one store with transactions. A transaction goes like this:
//
//   1. It begins. From now on, all its reads see the store as it was at this moment.
//      This is its snapshot.
//   2. It asks to commit. The request has a batch of writes, and the ranges that must not
//      have changed since the snapshot. These are its watched ranges.
//   3. If each watched range has the same keys and values as in the snapshot, the whole
//      batch is written at once, and the transaction is committed. If one differs, it is
//      aborted. A transaction that aborts writes nothing.
//
// For example, two transactions read key 1, watch it, and want to change it. The first
// one commits a new value. When the second one asks to commit, it is aborted.
//
// WHAT HAPPENS WITHOUT A CALL
//
// A running transaction can abort at any time, for a reason that has nothing to do with
// the client: a new leader, a shard that moves, or a timeout. A client can also wait for
// its answer for any time, or get none. Then it asks for the status later.
//
// WHAT IS NOT HERE
//
// Only what a client can see through some call is here. So there are no processes, no
// copies, and no moves of shards. There is also no time between the request to commit and
// the commit itself: in between, a client can see only that the transaction still runs. A
// client notices shards in one way: a transaction can use the keys of one shard only.
module store {
  import pezhai.* from "./pezhai"

  // ===== 1. WHAT A CLIENT CAN SEE =====

  type TransactionId = int

  // What a client sends to commit its transaction.
  type CommitRequest = {
    batch: WriteBatch,
    // The transaction depends on these ranges. They must still be as in its snapshot.
    watchedRanges: Set[KeyRange],
  }

  // A transaction that runs.
  type Transaction = {
    // It can use only keys in this range. In the cluster, this is the shard with the key
    // that the client wants.
    allowedRange: KeyRange,
    // The content of this range when the transaction began. All its reads see this.
    snapshot: KeyValues,
  }

  type Store = {
    content: KeyValues,
    // These have begun, and have not ended.
    runningTransactions: TransactionId -> Transaction,
    // These have ended. An id that is in one of these two sets stays there.
    committedIds: Set[TransactionId],
    abortedIds: Set[TransactionId],
  }

  // A store with this content, in which no transaction has begun.
  pure def newStore(content: KeyValues): Store = {
    content: content,
    runningTransactions: Map(),
    committedIds: Set(),
    abortedIds: Set(),
  }

  // ===== 2. THE CALLS =====
  //
  // Each call has a function that takes the store before the call, and returns the store
  // after it. If what it needs is not true, the store refuses it, and nothing changes.

  // --- STATUS ---
  //
  // BEFORE  The transaction has begun. Otherwise, the client does not have its id.
  // AFTER   Nothing changes. The client learns what became of the transaction. A real
  //         store can forget an old one. Then it must say so, and not guess.

  type Status = NeverBegan | Running | Committed | Aborted

  pure def statusIn(store: Store, id: TransactionId): Status =
    if (store.runningTransactions.keys().contains(id)) Running
    else if (store.committedIds.contains(id)) Committed
    else if (store.abortedIds.contains(id)) Aborted
    else NeverBegan

  // --- BEGIN ---
  //
  // BEFORE  No transaction with this id has ever begun.
  // AFTER   The transaction runs, and its snapshot is the content of this moment.

  pure def canBegin(store: Store, id: TransactionId): bool =
    statusIn(store, id) == NeverBegan

  pure def storeAfterBegin(
    store: Store, id: TransactionId, allowedRange: KeyRange
  ): Store =
    if (not(canBegin(store, id))) store
    else {
      val transaction = {
        allowedRange: allowedRange,
        snapshot: contentInRange(store.content, allowedRange),
      }
      { ...store, runningTransactions: store.runningTransactions.put(id, transaction) }
    }

  // --- READ ---
  //
  // BEFORE  The transaction runs.
  // AFTER   Nothing changes. The client gets what it wants of this content.

  pure def contentSeenBy(store: Store, id: TransactionId): KeyValues =
    store.runningTransactions.get(id).snapshot

  // --- COMMIT ---
  //
  // BEFORE  The transaction runs, and the request uses only keys that it may use.
  // AFTER   If no watched range has changed, the whole batch is written at once, and the
  //         transaction is committed. If one has changed, it is aborted.
  //
  // This compares values. So a range that changes and then changes back counts as
  // unchanged. A real store can compare versions instead. Then it aborts more often. It
  // may do so, because a transaction can abort at any time.

  // Whether the request writes and watches only keys in this range.
  pure def requestStaysInRange(request: CommitRequest, allowedRange: KeyRange): bool = {
    val putRanges = request.batch.valuesToPut.keys().map(key => singleKeyRange(key))
    val usedRanges =
      request.watchedRanges.union(request.batch.rangesToDelete).union(putRanges)
    usedRanges.forall(keyRange => rangeContains(allowedRange, keyRange))
  }

  // Whether the client may ask to commit. It can still be aborted then, see above.
  pure def canCommit(
    store: Store, id: TransactionId, request: CommitRequest
  ): bool = and {
    statusIn(store, id) == Running,
    requestStaysInRange(request, store.runningTransactions.get(id).allowedRange),
  }

  pure def storeAfterCommit(
    store: Store, id: TransactionId, request: CommitRequest
  ): Store =
    if (not(canCommit(store, id, request))) store
    else {
      val snapshot = store.runningTransactions.get(id).snapshot
      val nothingHasChanged = request.watchedRanges.forall(watched =>
        rangeIsUnchanged(watched, snapshot, store.content))
      if (nothingHasChanged) {
        content: contentAfterBatch(store.content, request.batch),
        runningTransactions: mapWithoutKey(store.runningTransactions, id),
        committedIds: store.committedIds.union(Set(id)),
        abortedIds: store.abortedIds,
      }
      else storeAfterAbort(store, Set(id))
    }

  // --- ABORT ---
  //
  // This happens if a client gives up. It can also happen at any time without a call, and
  // for many transactions at once.
  //
  // AFTER   Those of these transactions that were running are aborted. The content is the
  //         same.

  pure def storeAfterAbort(store: Store, ids: Set[TransactionId]): Store = {
    val runningIds = store.runningTransactions.keys()
    {
      ...store,
      runningTransactions:
        runningIds.exclude(ids).mapBy(id => store.runningTransactions.get(id)),
      abortedIds: store.abortedIds.union(runningIds.intersect(ids)),
    }
  }
}
