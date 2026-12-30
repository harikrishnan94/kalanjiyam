// Kalanjiyam as its users see it: one state, and transactions that read it and
// change it. It has no shards, copies, versions, or messages.
module kalanjiyam {
  import pezhai.* from "./pezhai"
  import transaction.* from "./transaction"

  var state: State

  action init = initWith(Map())
  action initWith(first: State): bool = all { state' = first, noTransactions }
  action unchanged = all { state' = state, keepTransactions }

  // Every transaction starts with one of these. The answer is nextTransaction, the
  // number of the new transaction. A Quint action returns nothing, so a client in a
  // scenario takes it in the same step.
  //
  // The step is between when the client asks and when it gets the answer. So the
  // snapshot has every write that was answered before the client asked, and none
  // that starts after the client has the answer.
  action beginRead = all { addTransaction(state, true), state' = state }
  // This one can also write, but only once and at its end.
  action beginReadWrite = all { addTransaction(state, false), state' = state }

  // The answer is contents(id, r).
  action read(id: TransactionId, r: Range): bool = all {
    trackRead(id, r),
    state' = state,
  }
  def contents(id: TransactionId, r: Range): State =
    transactions.get(id).snapshot.within(r)

  // Ends the transaction. If all that it has read is still true, it makes all changes
  // and is Committed. Otherwise, it makes none and is Aborted. This is one step, so
  // the transactions that commit are strictly serializable.
  //
  // The answer is statusOf(id). A client that does not get it can ask for the status
  // later, or send the write again. The store makes the changes only once.
  //
  // It removes every key that is in the ranges at this step, also those that the
  // client has not seen.
  action write(id: TransactionId, changes: Changes): bool =
    writeWatching(id, changes, readSetOf(id))

  // The same, but depends only on the watched ranges, which must be part of what the
  // transaction has read. The rest may have changed. So the client must know that
  // the rest does not matter for its changes.
  action writeWatching(
    id: TransactionId, changes: Changes, watched: Set[Range]
  ): bool = all {
    changes != puts(Map()),
    isRunning(id) implies and {
      not(transactions.get(id).readOnly),
      watched.forall(r => hasRead(id, r)),
    },
    // It does not matter if the ranges changed in between and changed back.
    val commits = and {
      isRunning(id),
      watched.forall(r => contents(id, r) == state.within(r)),
    }
    all {
      state' = if (commits) apply(state, changes) else state,
      finishTransaction(id, if (commits) Committed else Aborted),
    }
  }

  // Ends a transaction without a write. Can happen at any time. It stands for a
  // client that is done, for the timeout of the transaction, and for a server that
  // lost it.
  action endTransaction(id: TransactionId): bool = all {
    finishTransaction(id, Aborted),
    state' = state,
  }
}
