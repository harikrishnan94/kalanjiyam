// The transactions that clients have started.
module transaction {
  import pezhai.* from "./pezhai"

  type TransactionId = int

  // Aborted means that the transaction has ended and changed nothing.
  type Status = Running | Committed | Aborted

  type Transaction = {
    // The state of the store when the transaction started. All its reads see this.
    snapshot: State,
    readOnly: bool,
    // The ranges that it has read. Only kept for a transaction that can write.
    readSet: Set[Range],
  }

  // The running transactions. One that has ended keeps only its status.
  var transactions: TransactionId -> Transaction
  var ended: TransactionId -> Status
  // The store never uses a number again. So a late request cannot reach the
  // transaction of another client.
  var nextTransaction: TransactionId

  def isRunning(id: TransactionId): bool = transactions.keys().contains(id)
  def statusOf(id: TransactionId): Status =
    if (isRunning(id)) Running else ended.get(id)

  def readSetOf(id: TransactionId): Set[Range] =
    if (isRunning(id)) transactions.get(id).readSet else Set()
  // One or more reads together cover the whole range.
  def hasRead(id: TransactionId, r: Range): bool =
    r.begin.to(r.end - 1).forall(k => readSetOf(id).exists(done => done.covers(k)))

  action noTransactions = all {
    transactions' = Map(),
    ended' = Map(),
    nextTransaction' = 1,
  }

  action keepTransactions = all {
    transactions' = transactions,
    ended' = ended,
    nextTransaction' = nextTransaction,
  }

  action addTransaction(state: State, readOnly: bool): bool = all {
    transactions' = transactions.put(nextTransaction,
      { snapshot: state, readOnly: readOnly, readSet: Set() }),
    ended' = ended,
    nextTransaction' = nextTransaction + 1,
  }

  action trackRead(id: TransactionId, r: Range): bool = all {
    isRunning(id),
    transactions' = transactions.setBy(id, t =>
      if (t.readOnly) t else { ...t, readSet: t.readSet.union(Set(r)) }),
    ended' = ended,
    nextTransaction' = nextTransaction,
  }

  // The first status stays, so a client can safely send its last request again.
  action finishTransaction(id: TransactionId, status: Status): bool =
    if (isRunning(id)) all {
      transactions' =
        transactions.keys().exclude(Set(id)).mapBy(t => transactions.get(t)),
      ended' = ended.put(id, status),
      nextTransaction' = nextTransaction,
    } else keepTransactions
}
