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
// The other proofs cannot show this. They compare the cluster with the store. So they do
// not notice if the store itself is wrong.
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

  // The committed transactions, in the order in which they committed, each with what its
  // client has asked for.
  type Commit = { id: TransactionId, transaction: Transaction, request: CommitRequest }
  var commitHistory: List[Commit]

  // How many transactions were committed when each transaction began.
  var commitsBeforeBegin: TransactionId -> int

  // The content after the first transactions of the history, up to this count.
  def contentAfterCommits(count: int): KeyValues =
    // Starts with the first content, and writes one batch after the other.
    commitHistory.slice(0, count).foldl(FIRST_CONTENT, (content, commit) =>
      contentAfterBatch(content, commit.request.batch))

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
    val contentAtBegin =
      contentAfterCommits(commitsBeforeBegin.get(commitHistory[i].id))
    // Positions start at 0. So i transactions have committed before this one.
    val contentJustBeforeCommit = contentAfterCommits(i)
    commitHistory[i].request.watchedRanges.forall(watched =>
      rangeIsUnchanged(watched, contentAtBegin, contentJustBeforeCommit))
  })

  // Each transaction that has begun is running, committed, or aborted, and never two of
  // these. A committed one is in the history, so its client has asked for it. If a client
  // may ask to commit, then this call ends the transaction, so the client gets an answer.
  val everyTransactionHasOneStatus = {
    val runningIds = currentStore.runningTransactions.keys()
    val committedIds = currentStore.committedIds
    val abortedIds = currentStore.abortedIds
    and {
      runningIds.union(committedIds).union(abortedIds) == commitsBeforeBegin.keys(),
      committedIds.intersect(abortedIds) == Set(),
      runningIds.intersect(committedIds.union(abortedIds)) == Set(),
      committedIds == commitHistory.indices().map(i => commitHistory[i].id),
      runningIds.forall(id =>
        possibleRequests(ALL_KEYS, VALUE_OF_CLIENT.get(id)).forall(request =>
          canCommit(currentStore, id, request) implies
            statusIn(storeAfterCommit(currentStore, id, request), id) != Running)),
    }
  }

  val allPromisesHold = and {
    transactionsWriteAllOrNothing,
    readsShowOneMoment,
    watchedRangesUnchangedAtCommit,
    everyTransactionHasOneStatus,
  }

  // ===== 4. THE STEPS THAT THE CHECKER TRIES =====

  action start = all {
    currentStore' = newStore(FIRST_CONTENT),
    commitHistory' = [],
    commitsBeforeBegin' = Map(),
  }

  action step = any {
    aTransactionBegins,
    aClientCommits,
    aTransactionAborts,
  }

  // A transaction begins, for any range of the keys. This also tries the ids that are
  // used already. The store must refuse those, so that nothing changes.
  action aTransactionBegins = {
    val usedIds = commitsBeforeBegin.keys()
    nondet id = 1.to(usedIds.size() + 1).oneOf()
    nondet begin = keysInRange(ALL_KEYS).oneOf()
    nondet end = keysInRange(ALL_KEYS).map(key => key + 1).oneOf()
    all {
      id <= CLIENT_COUNT,
      begin < end,
      currentStore' = storeAfterBegin(currentStore, id, { begin: begin, end: end }),
      commitHistory' = commitHistory,
      commitsBeforeBegin' =
        if (usedIds.contains(id)) commitsBeforeBegin
        else commitsBeforeBegin.put(id, commitHistory.length()),
    }
  }

  // A client asks to commit. If the store says "committed", this goes into the history.
  action aClientCommits = {
    nondet id = currentStore.runningTransactions.keys().oneOf()
    nondet request = possibleRequests(ALL_KEYS, VALUE_OF_CLIENT.get(id)).oneOf()
    val storeAfterwards = storeAfterCommit(currentStore, id, request)
    val commit = {
      id: id, transaction: currentStore.runningTransactions.get(id), request: request
    }
    all {
      currentStore' = storeAfterwards,
      commitHistory' =
        if (statusIn(storeAfterwards, id) == Committed) commitHistory.append(commit)
        else commitHistory,
      commitsBeforeBegin' = commitsBeforeBegin,
    }
  }

  action aTransactionAborts = {
    nondet id = currentStore.runningTransactions.keys().oneOf()
    all {
      currentStore' = storeAfterAbort(currentStore, Set(id)),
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
