// STORE: what a client sees.
//
// Simple model. It is the promise of Kalanjiyam to its clients. store_promises.qnt proves
// what a client can rely on here. The big model in kalanjiyam.qnt acts like this store.
//
// THE STORY
//
// For a client, Kalanjiyam is one store with transactions. A transaction goes like this:
//
//   1. It begins. From now on, all its reads see the store as it was at this moment.
//      This is its snapshot.
//   2. It asks to commit. The request has a batch of writes, and the ranges that must not
//      have changed since the snapshot. These are its watched ranges.
//   3. It can commit if each watched range has the same keys and values as in the
//      snapshot. Then its whole batch is written at once. If one differs, it cannot
//      commit. A transaction that aborts writes nothing.
//
// For example, two transactions read key 1, watch it, and want to change it. The first
// one commits a new value. Now the second one cannot commit, so it aborts.
//
// A transaction can also abort at any time for a reason that has nothing to do with the
// client: a new leader, a shard that moves, or a timeout. And no step has to happen. So a
// client can wait for any time, for example while a shard moves. If it gets no answer, it
// can ask for the status of its transaction later.
//
// The store leaves out processes, copies, and the moves of shards. A client notices
// shards in one way only: a transaction can use the keys of one shard, and no others. The
// store commits one transaction after the other, because the real store must look like
// that.
//
// HOW OTHER FILES USE THIS
//
// A proof shows that a more real model acts like this store. It looks at each step of the
// real model, and calls isAllowedStoreStep with the store before and after it. The answer
// must be yes. Many real steps change nothing here, and that is allowed too. If one real
// step is several steps here, the proof must check them one by one.
//
// This check has two limits. It finds wrong steps, but it does not notice if nothing
// happens at all. And it sees only the store. So each proof must show by itself that a
// request arrives as the client has sent it, and that a read gets the right answer.
module store {
  import pezhai.* from "./pezhai"

  // ===== 1. WHAT THE DATA LOOKS LIKE =====

  type TransactionId = int

  // What a client sends to commit its transaction.
  type CommitRequest = {
    batch: WriteBatch,
    // The transaction depends on these ranges. They must still be as in its snapshot.
    watchedRanges: Set[KeyRange],
  }
  // No request yet. It looks like a request that writes nothing and watches nothing. So a
  // client cannot send such a request. It would have no effect anyway.
  pure val NO_REQUEST: CommitRequest = { batch: EMPTY_BATCH, watchedRanges: Set() }

  type Transaction = {
    // The transaction can use only keys in this range. In the big model, it is the shard
    // with the key that the client wants.
    allowedRange: KeyRange,
    // The content of this range when the transaction began. All its reads see this. A
    // read changes nothing, so reads are not steps of this model.
    snapshot: KeyValues,
    // NO_REQUEST until the client asks to commit.
    commitRequest: CommitRequest,
  }

  type Store = {
    content: KeyValues,
    // These have begun, and have not ended.
    runningTransactions: TransactionId -> Transaction,
    // These have ended. A client can always ask whether its transaction is here. An id
    // that is in one of these two sets stays there.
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

  // ===== 2. QUESTIONS: these change nothing =====

  // Whether the request writes and watches only keys in this range.
  pure def requestStaysInRange(request: CommitRequest, allowedRange: KeyRange): bool = {
    val putRanges = request.batch.valuesToPut.keys().map(key => singleKeyRange(key))
    val usedRanges =
      request.watchedRanges.union(request.batch.rangesToDelete).union(putRanges)
    usedRanges.forall(keyRange => rangeContains(allowedRange, keyRange))
  }

  // A transaction can ask to commit only once, only for keys that it may use, and not
  // with an empty request. The id must be one of a running transaction.
  pure def canRequestCommit(
    store: Store, id: TransactionId, request: CommitRequest
  ): bool = {
    val transaction = store.runningTransactions.get(id)
    and {
      transaction.commitRequest == NO_REQUEST,
      request != NO_REQUEST,
      requestStaysInRange(request, transaction.allowedRange),
    }
  }

  // Whether the transaction can commit now. The client must have asked for it, and each
  // watched range must have the same keys and values as in the snapshot. If it watches
  // all that it has read, then it has the same effect as if it ran now, alone.
  //
  // This compares values. So a range that changes and then changes back counts as
  // unchanged. A real store can compare versions instead. Then it aborts more often, and
  // that is always allowed.
  //
  // If a watched range differs when the client asks to commit, the real store aborts the
  // transaction at once. Here it can stay for some time. This allows more than the real
  // store does, so it is safe.
  pure def canCommit(store: Store, id: TransactionId): bool = {
    val transaction = store.runningTransactions.get(id)
    and {
      transaction.commitRequest != NO_REQUEST,
      transaction.commitRequest.watchedRanges.forall(keyRange =>
        rangeIsUnchanged(keyRange, transaction.snapshot, store.content)),
    }
  }

  // The running transactions without these ones.
  pure def runningWithout(
    store: Store, ids: Set[TransactionId]
  ): TransactionId -> Transaction = {
    val remainingIds = store.runningTransactions.keys().exclude(ids)
    remainingIds.mapBy(id => store.runningTransactions.get(id))
  }

  // ===== 3. THE STEPS: each one takes the old store and returns the new one =====

  // A transaction begins, and gets its snapshot.
  pure def storeAfterBegin(
    store: Store, id: TransactionId, allowedRange: KeyRange
  ): Store = {
    val newTransaction = {
      allowedRange: allowedRange,
      snapshot: contentInRange(store.content, allowedRange),
      commitRequest: NO_REQUEST,
    }
    { ...store, runningTransactions: store.runningTransactions.put(id, newTransaction) }
  }

  // The client asks to commit. Nothing is written yet.
  pure def storeAfterRequest(
    store: Store, id: TransactionId, request: CommitRequest
  ): Store = {
    val transaction = store.runningTransactions.get(id)
    val withRequest = { ...transaction, commitRequest: request }
    { ...store, runningTransactions: store.runningTransactions.set(id, withRequest) }
  }

  // The transaction commits, and its whole batch is written at once.
  pure def storeAfterCommit(store: Store, id: TransactionId): Store = {
    val batch = store.runningTransactions.get(id).commitRequest.batch
    {
      content: contentAfterBatch(store.content, batch),
      runningTransactions: runningWithout(store, Set(id)),
      committedIds: store.committedIds.union(Set(id)),
      abortedIds: store.abortedIds,
    }
  }

  // These transactions abort. This can happen to any transaction at any time, also to one
  // that could commit.
  pure def storeAfterAbort(store: Store, ids: Set[TransactionId]): Store = {
    ...store,
    runningTransactions: runningWithout(store, ids),
    abortedIds: store.abortedIds.union(ids),
  }

  // ===== 4. WHICH STEPS ARE ALLOWED =====

  // Whether the new state is the old one after one step of this file, or the same state.
  //
  // Nobody says which step it was. So each part of the "or" tries one kind of step. It
  // takes the id and the request from the new state, does this step on the old state, and
  // compares the result with the new state.
  pure def isAllowedStoreStep(old: Store, new: Store): bool = {
    val oldIds = old.runningTransactions.keys()
    val newIds = new.runningTransactions.keys()
    val endedIds = old.committedIds.union(old.abortedIds)
    or {
      new == old,
      // One transaction begins. Its id was never used before.
      newIds.exclude(oldIds).exists(id => and {
        not(endedIds.contains(id)),
        new == storeAfterBegin(old, id, new.runningTransactions.get(id).allowedRange),
      }),
      // One transaction asks to commit.
      oldIds.intersect(newIds).exists(id => {
        val request = new.runningTransactions.get(id).commitRequest
        canRequestCommit(old, id, request) and new == storeAfterRequest(old, id, request)
      }),
      // One transaction commits.
      oldIds.exists(id => canCommit(old, id) and new == storeAfterCommit(old, id)),
      // Any number of transactions abort at once, for example when a new leader comes.
      // These are the ids that no longer run.
      new == storeAfterAbort(old, oldIds.exclude(newIds)),
    }
  }
}
