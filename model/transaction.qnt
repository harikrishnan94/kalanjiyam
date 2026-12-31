// How the model keeps track of the transactions that have not sent their write. This is
// only in the model. An implementation can do it in any way, if the model allows all of
// its answers. For example, it can compare versions in place of whole snapshots, and
// abort a transaction without need.
//
// There is no table for the others. kalanjiyam.qnt finds their status in the writes of
// the group.
module transaction {
  import pezhai.* from "./pezhai"
  import route.* from "./route"

  type TransactionId = int

  // Aborted means that the transaction has changed nothing, and never will.
  type Status = Running | Committed | Aborted

  type Transaction = {
    // The only shard whose keys it can use. The leader ends the transaction before the
    // shard moves, splits, or merges. One of an older leader can still read after that,
    // but never commits.
    shard: Shard,
    // The group and the term of the leader that started it. No other leader knows it.
    group: GroupId,
    term: int,
    // What the shard held when the transaction started. All its reads see this.
    snapshot: State,
    readOnly: bool,
    // The ranges that it has read. Only kept for a transaction that can write.
    readSet: Set[Range],
  }

  var transactions: TransactionId -> Transaction
  var nextTransaction: TransactionId

  def isOpen(id: TransactionId): bool = transactions.keys().contains(id)
  def canUse(id: TransactionId, r: Range): bool =
    isOpen(id) and transactions.get(id).shard.range.includes(r)

  def readSetOf(id: TransactionId): Set[Range] =
    if (isOpen(id)) transactions.get(id).readSet else Set()
  // One or more reads together cover the whole range.
  def hasRead(id: TransactionId, r: Range): bool =
    r.keysIn().forall(k => readSetOf(id).exists(done => done.covers(k)))

  action noTransactions = all { transactions' = Map(), nextTransaction' = 1 }

  action keepTransactions = all {
    transactions' = transactions,
    nextTransaction' = nextTransaction,
  }

  action addTransaction(
    shard: Shard, group: GroupId, term: int, snapshot: State, readOnly: bool
  ): bool = all {
    transactions' = transactions.put(nextTransaction, {
      shard: shard, group: group, term: term,
      snapshot: snapshot, readOnly: readOnly, readSet: Set(),
    }),
    nextTransaction' = nextTransaction + 1,
  }

  action trackRead(id: TransactionId, r: Range): bool = all {
    isOpen(id),
    transactions' = transactions.setBy(id, t =>
      if (t.readOnly) t else { ...t, readSet: t.readSet.union(Set(r)) }),
    nextTransaction' = nextTransaction,
  }

  action removeTransactions(ids: Set[TransactionId]): bool = all {
    transactions' = transactions.keys().exclude(ids).mapBy(id => transactions.get(id)),
    nextTransaction' = nextTransaction,
  }
}
