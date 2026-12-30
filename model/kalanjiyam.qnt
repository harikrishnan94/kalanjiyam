// Kalanjiyam: transactions that read and change keys on any of the nodes. Each node
// has a Pezhai with one or more shards. To users, all of them look like one state.
// There are no copies, versions, or messages.
//
// A write locks the whole store until every Pezhai has made its changes. Until then,
// no transaction can start or write. The others can still read, and can end.
//
// What a Pezhai holds and the lock survive every failure. So a write that has
// committed always finishes, even if the server that ran it is gone.
module kalanjiyam {
  import pezhai.* from "./pezhai"
  import transaction.* from "./transaction"

  type Node = int
  var pezhais: Node -> Pezhai
  def state: State = combine(pezhais.keys().map(n => pezhais.get(n).allShards()))
  def isSupported(r: Range): bool =
    r.begin.to(r.end - 1).forall(k =>
      pezhais.keys().exists(n => pezhais.get(n).supports(k)))

  // The changes of a write that has committed, for each node that has yet to make
  // them. Until none is left, state has only some of the changes.
  var remaining: Node -> Changes
  def locked: bool = remaining.keys() != Set()

  // Takes the shards of each node. They must not overlap, and they never split or
  // move. The store supports only the keys in them.
  action initWith(shards: Node -> Set[Range], first: State): bool = all {
    pezhais' = shards.keys().mapBy(n => fill(shards.get(n), first)),
    remaining' = Map(),
    noTransactions,
  }
  action keepStore = all { pezhais' = pezhais, remaining' = remaining }
  action unchanged = all { keepStore, keepTransactions }

  // What clients can ask for. They know nothing about nodes and shards.
  //
  // Every transaction starts with one of these. The answer is nextTransaction, the
  // number of the new transaction. A Quint action returns nothing, so a client in a
  // scenario takes it in the same step.
  //
  // The step is between when the client asks and when it gets the answer. So the
  // snapshot has every write that was answered before the client asked, and none
  // that starts after the client has the answer.
  action beginRead = all { not(locked), addTransaction(state, true), keepStore }
  // This one can also write, but only once and at its end.
  action beginReadWrite = all { not(locked), addTransaction(state, false), keepStore }

  // The answer is contents(id, r).
  action read(id: TransactionId, r: Range): bool = all {
    isSupported(r),
    trackRead(id, r),
    keepStore,
  }
  def contents(id: TransactionId, r: Range): State =
    transactions.get(id).snapshot.within(r)

  // Ends the transaction. If all that it has read is still true, it makes all changes
  // and is Committed. Otherwise, it makes none and is Aborted. No transaction starts
  // or commits while only some nodes have made their changes. So the transactions
  // that commit are strictly serializable.
  //
  // A write takes the lock, and then each node compares what it holds with the
  // snapshot. This is one step here, because no node can change under the lock.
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
    changes.removes.forall(r => isSupported(r)),
    changes.puts.keys().forall(k => isSupported(only(k))),
    changes != puts(Map()),
    isRunning(id) implies and {
      not(transactions.get(id).readOnly),
      watched.forall(r => hasRead(id, r)),
    },
    not(locked),
    // It does not matter if the ranges changed in between and changed back.
    val commits = and {
      isRunning(id),
      watched.forall(r => contents(id, r) == state.within(r)),
    }
    all {
      pezhais' = pezhais,
      remaining' = if (commits) pezhais.keys().mapBy(_ => changes) else Map(),
      finishTransaction(id, if (commits) Committed else Aborted),
    }
  }

  // Ends a transaction without a write. Can happen at any time. It stands for a
  // client that is done, for the timeout of the transaction, and for a server that
  // lost it.
  action endTransaction(id: TransactionId): bool = all {
    finishTransaction(id, Aborted),
    keepStore,
  }

  // What the store does by itself. Clients cannot ask for it or see it, but a scenario
  // must let it happen.
  //
  // One node makes the changes of a write that has committed. The nodes cannot all do
  // this at the same moment, so each one is a step. The last one unlocks the store.
  action internalStep = {
    nondet node = remaining.keys().oneOf()
    all {
      pezhais' = pezhais.setBy(node, pezhai =>
        pezhai.applyToShards(remaining.get(node))),
      remaining' = remaining.keys().exclude(Set(node)).mapBy(n => remaining.get(n)),
      keepTransactions,
    }
  }
}
