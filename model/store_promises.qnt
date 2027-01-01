// STORE PROMISES: what a client can rely on.
//
// Proof for store.qnt. The checker goes through every state that a few clients can reach,
// and checks each promise in it. The numbers of clients and keys are at the end.
//
// HOW THE PROOF WORKS
//
// The proof keeps a history of all committed transactions, in their order. Then it
// compares the store with this history. For example, after transactions 2 and 1 have
// committed, the content must be the first content with the batch of 2, and then the
// batch of 1.
//
// The other proofs cannot show this. They compare a more real model with the store. So
// they do not notice if the store itself is wrong.
module store_promises {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import clients.* from "./clients"

  // ===== 1. THE SIZES: each proof at the end sets them =====

  // Each client has one transaction, with the same number: client 1 has transaction 1. A
  // client with two is the same as two clients.
  const CLIENT_COUNT: int
  const ALL_KEYS: KeyRange

  // At the start, each key has this value.
  pure val FIRST_CONTENT = keysInRange(ALL_KEYS).mapBy(_ => "first")

  // ===== 2. THE STORE, AND WHAT THE PROOF REMEMBERS =====

  var currentStore: Store

  // What the clients have asked for, without the transactions that are aborted.
  var requestsSent: TransactionId -> CommitRequest

  // The committed transactions, in the order in which they committed.
  var commitHistory: List[{ id: TransactionId, transaction: Transaction }]

  // How many transactions were committed when each transaction began.
  var commitsBeforeBegin: TransactionId -> int

  // The content after the first transactions of the history, up to this count.
  def contentAfterCommits(count: int): KeyValues =
    // Starts with the first content, and writes one batch after the other.
    commitHistory.slice(0, count).foldl(FIRST_CONTENT, (content, done) =>
      contentAfterBatch(content, requestsSent.get(done.id).batch))

  // ===== 3. THE PROMISES =====

  // A committed transaction writes its whole batch. Any other transaction writes nothing.
  val transactionsWriteAllOrNothing =
    currentStore.content == contentAfterCommits(commitHistory.length())

  // All reads of a transaction see the store at one moment. They see everything that was
  // committed before the transaction began, and nothing later.
  def snapshotIsOneMoment(id: TransactionId, transaction: Transaction): bool = {
    val contentAtBegin = contentAfterCommits(commitsBeforeBegin.get(id))
    transaction.snapshot == contentInRange(contentAtBegin, transaction.allowedRange)
  }
  val readsShowOneMoment = {
    val running = currentStore.runningTransactions
    and {
      running.keys().forall(id => snapshotIsOneMoment(id, running.get(id))),
      commitHistory.indices().forall(i =>
        snapshotIsOneMoment(commitHistory[i].id, commitHistory[i].transaction)),
    }
  }

  // When a transaction commits, its watched ranges are still as they were when it began.
  // So if each transaction watches all that it reads, the result is the same as if they
  // ran one after the other.
  val watchedRangesUnchangedAtCommit = commitHistory.indices().forall(i => {
    val id = commitHistory[i].id
    val contentAtBegin = contentAfterCommits(commitsBeforeBegin.get(id))
    // Positions start at 0. So i transactions have committed before this one.
    val contentJustBeforeCommit = contentAfterCommits(i)
    requestsSent.get(id).watchedRanges.forall(watched =>
      rangeIsUnchanged(watched, contentAtBegin, contentJustBeforeCommit))
  })

  // Each transaction that has begun is running, committed, or aborted, and never two of
  // these. A committed one is in the history, and its client has asked for it.
  val everyTransactionHasOneStatus = {
    val runningIds = currentStore.runningTransactions.keys()
    val committedIds = currentStore.committedIds
    val abortedIds = currentStore.abortedIds
    and {
      runningIds.union(committedIds).union(abortedIds) == commitsBeforeBegin.keys(),
      committedIds.intersect(abortedIds) == Set(),
      runningIds.intersect(committedIds.union(abortedIds)) == Set(),
      committedIds == commitHistory.indices().map(i => commitHistory[i].id),
      committedIds.subseteq(requestsSent.keys()),
    }
  }

  // isAllowedStoreStep refuses three kinds of wrong steps: a commit that is not possible,
  // a request that is not possible, and a second begin after the end. The other proofs
  // compare with this check, and not with the steps. So a mistake in it would make them
  // worthless.
  val storeStepCheckIsExact = and {
    currentStore.runningTransactions.keys().forall(id => and {
      // It allows a commit exactly when the transaction can commit.
      isAllowedStoreStep(currentStore, storeAfterCommit(currentStore, id)) ==
        canCommit(currentStore, id),
      // It allows a request exactly when the client can send it. But if the transaction
      // already has this request, or both are NO_REQUEST, then nothing changes. That is
      // always allowed.
      possibleRequests(ALL_KEYS, VALUE_OF_CLIENT.get(id)).forall(request => {
        val changesNothing =
          currentStore.runningTransactions.get(id).commitRequest == request
        isAllowedStoreStep(currentStore, storeAfterRequest(currentStore, id, request)) ==
          (canRequestCommit(currentStore, id, request) or changesNothing)
      }),
    }),
    // A transaction that has ended never begins again.
    currentStore.committedIds.union(currentStore.abortedIds).forall(id =>
      not(isAllowedStoreStep(currentStore, storeAfterBegin(currentStore, id, ALL_KEYS)))),
  }

  val allPromisesHold = and {
    transactionsWriteAllOrNothing,
    readsShowOneMoment,
    watchedRangesUnchangedAtCommit,
    everyTransactionHasOneStatus,
    storeStepCheckIsExact,
  }

  // ===== 4. THE STEPS THAT THE CHECKER TRIES =====

  action start = all {
    currentStore' = newStore(FIRST_CONTENT),
    requestsSent' = Map(),
    commitHistory' = [],
    commitsBeforeBegin' = Map(),
  }

  action step = any {
    aTransactionBegins,
    aClientRequestsCommit,
    aTransactionCommits,
    aTransactionAborts,
  }

  // The next transaction begins, for any range of the keys.
  action aTransactionBegins = {
    val id = commitsBeforeBegin.keys().size() + 1
    nondet begin = keysInRange(ALL_KEYS).oneOf()
    nondet end = keysInRange(ALL_KEYS).map(key => key + 1).oneOf()
    all {
      id <= CLIENT_COUNT,
      begin < end,
      currentStore' = storeAfterBegin(currentStore, id, { begin: begin, end: end }),
      requestsSent' = requestsSent,
      commitHistory' = commitHistory,
      commitsBeforeBegin' = commitsBeforeBegin.put(id, commitHistory.length()),
    }
  }

  action aClientRequestsCommit = {
    nondet id = currentStore.runningTransactions.keys().oneOf()
    nondet request = possibleRequests(ALL_KEYS, VALUE_OF_CLIENT.get(id)).oneOf()
    all {
      canRequestCommit(currentStore, id, request),
      currentStore' = storeAfterRequest(currentStore, id, request),
      requestsSent' = requestsSent.put(id, request),
      commitHistory' = commitHistory,
      commitsBeforeBegin' = commitsBeforeBegin,
    }
  }

  action aTransactionCommits = {
    nondet id = currentStore.runningTransactions.keys().oneOf()
    val transaction = currentStore.runningTransactions.get(id)
    all {
      canCommit(currentStore, id),
      currentStore' = storeAfterCommit(currentStore, id),
      requestsSent' = requestsSent,
      commitHistory' = commitHistory.append({ id: id, transaction: transaction }),
      commitsBeforeBegin' = commitsBeforeBegin,
    }
  }

  action aTransactionAborts = {
    nondet id = currentStore.runningTransactions.keys().oneOf()
    all {
      currentStore' = storeAfterAbort(currentStore, Set(id)),
      requestsSent' = mapWithoutKey(requestsSent, id),
      commitHistory' = commitHistory,
      commitsBeforeBegin' = commitsBeforeBegin,
    }
  }
}

// ===== 5. THE PROOFS: each one goes through every case for its sizes =====

// 4 clients on 1 key.
module store_clients {
  import store_promises(CLIENT_COUNT = 4, ALL_KEYS = { begin: 1, end: 2 }).*
}

// 3 clients on 2 keys. Each one uses one of them or both.
module store_keys {
  import store_promises(CLIENT_COUNT = 3, ALL_KEYS = { begin: 1, end: 3 }).*
}
