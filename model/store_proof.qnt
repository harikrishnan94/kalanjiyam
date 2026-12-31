// Proof for store.qnt: what a client can rely on. The sizes are at the end.
//
// The layers cannot show this: they compare themselves with the store, so they do not
// notice if the store itself is wrong.
module store_promises {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import clients.* from "./clients"

  const CLIENTS: int
  const KEYS: Range

  pure val FIRST = KEYS.keysIn().mapBy(_ => "first")

  var now: Store
  // What the clients have asked for, except for transactions that are aborted.
  var sent: TransactionId -> Request
  // The committed transactions in their order.
  var history: List[{ id: TransactionId, transaction: Transaction }]
  // How many were committed when a transaction started.
  var before: TransactionId -> int

  // The content after this many transactions of the history, one after the other.
  def contentAfter(count: int): State = history.slice(0, count).foldl(FIRST,
    (state, done) => state.apply(sent.get(done.id).changes))

  // A committed transaction makes all of its changes, and any other makes none.
  val allOrNothing = now.content == contentAfter(history.length())
  // All reads of a transaction see one moment. It has everything that was committed
  // before the transaction started, and nothing later.
  def seesOneMoment(id: TransactionId, t: Transaction): bool =
    t.seen == contentAfter(before.get(id)).within(t.scope)
  val oneMoment = and {
    now.running.keys().forall(id => seesOneMoment(id, now.running.get(id))),
    history.indices().forall(i => seesOneMoment(history[i].id, history[i].transaction)),
  }
  // All that a transaction depends on is the same at its place in the history as when it
  // started. So if each one watches all that it has read, the history has the same effect
  // as if each one ran alone.
  val stillTrue = history.indices().forall(i => {
    val id = history[i].id
    sent.get(id).watched.forall(r =>
      contentAfter(i).within(r) == contentAfter(before.get(id)).within(r))
  })
  // Each transaction has exactly one status. If it is committed, the client has asked for
  // it, and the history has it.
  val oneStatus = and {
    now.committed.subseteq(sent.keys()),
    now.committed == history.indices().map(i => history[i].id),
    now.committed.intersect(now.aborted) == Set(),
    now.running.keys().intersect(now.committed.union(now.aborted)) == Set(),
    now.running.keys().union(now.committed).union(now.aborted) == before.keys(),
  }
  // The layers compare themselves with isStep and not with the steps below. So it must
  // refuse what these can never do.
  val isStepIsRight = and {
    now.running.keys().forall(id => and {
      now.isStep(now.commit(id)) == now.canCommit(id),
      KEYS.requests(VALUES.get(id)).forall(r => now.isStep(now.ask(id, r)) ==
        (now.canAsk(id, r) or now.running.get(id).asked == r)),
    }),
    now.committed.union(now.aborted).forall(id => not(now.isStep(now.begin(id, KEYS)))),
  }
  val safe = and { oneStatus, allOrNothing, oneMoment, stillTrue, isStepIsRight }

  action start =
    all { now' = holding(FIRST), sent' = Map(), history' = [], before' = Map() }
  action step = any {
    {
      val id = before.keys().size() + 1
      nondet first = KEYS.keysIn().oneOf()
      nondet end = KEYS.keysIn().map(k => k + 1).oneOf()
      all {
        id <= CLIENTS and first < end,
        now' = now.begin(id, { begin: first, end: end }),
        sent' = sent,
        history' = history,
        before' = before.put(id, history.length()),
      }
    },
    {
      nondet id = now.running.keys().oneOf()
      nondet request = KEYS.requests(VALUES.get(id)).oneOf()
      all {
        now.canAsk(id, request),
        now' = now.ask(id, request),
        sent' = sent.put(id, request),
        history' = history,
        before' = before,
      }
    },
    {
      nondet id = now.running.keys().filter(id => now.canCommit(id)).oneOf()
      all {
        now' = now.commit(id),
        sent' = sent,
        history' = history.append({ id: id, transaction: now.running.get(id) }),
        before' = before,
      }
    },
    {
      nondet id = now.running.keys().oneOf()
      all {
        now' = now.abort(Set(id)),
        sent' = sent.without(id),
        history' = history,
        before' = before,
      }
    },
  }
}

// 4 clients on 1 key.
module store_clients {
  import store_promises(CLIENTS = 4, KEYS = { begin: 1, end: 2 }).*
}

// 3 clients on 2 keys. Each one uses one of them or both.
module store_keys {
  import store_promises(CLIENTS = 3, KEYS = { begin: 1, end: 3 }).*
}
