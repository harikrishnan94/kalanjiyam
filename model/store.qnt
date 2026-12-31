// Simple model: what a client sees. store_promises.qnt has its proof.
//
// What Kalanjiyam is for a client: a store with transactions that can fail. A transaction
// starts, reads, and asks to commit. Then it commits or aborts. It cannot commit if
// something that it depends on has changed. It can also abort at any time for a reason
// that has nothing to do with the client: a new leader, a shard that moves, or a timeout.
//
// No step has to happen. So a client can also wait for any time, for example while a
// shard is on its way. If it gets no answer, it can ask for the status later.
//
// The store leaves out only what a client cannot tell: processes, copies, and shards. It
// commits one transaction after the other, because the real one must look like that too.
//
// The model is built in layers. Each layer hides one concern and acts like something
// simpler. The layers above it use only the simple one. The big model in kalanjiyam.qnt
// acts like this store. Its header says how the layers fit together.
//
// A layer acts like this store if each of its steps is the same as no step, one step, or
// more steps in a row here. isStep checks for one step or none. This shows that nothing
// wrong happens. It does not show that anything happens at all. isStep also cannot know
// what the client has sent, or what a read has answered. The layer must show both itself.
module store {
  import pezhai.* from "./pezhai"

  type TransactionId = int

  // What a client asks for at the end of its transaction. The transaction depends on the
  // watched ranges: they must still be as it has seen them.
  type Request = { changes: Changes, watched: Set[Range] }
  pure val NOTHING: Request = { changes: puts(Map()), watched: Set() }

  type Transaction = {
    // It uses only keys in this range.
    scope: Range,
    // What the store held there when the transaction started. All its reads see this.
    // They change nothing, so they are not steps here.
    seen: State,
    asked: Request,
  }

  type Store = {
    content: State,
    running: TransactionId -> Transaction,
    // A client can always ask if its transaction is in one of these. It stays there.
    committed: Set[TransactionId],
    // These have changed nothing, and never will.
    aborted: Set[TransactionId],
  }

  pure def holding(content: State): Store =
    { content: content, running: Map(), committed: Set(), aborted: Set() }
  pure def endIn(store: Store, ids: Set[TransactionId]): TransactionId -> Transaction =
    store.running.keys().exclude(ids).mapBy(id => store.running.get(id))

  // The steps.

  pure def begin(store: Store, id: TransactionId, scope: Range): Store = { ...store,
    running: store.running.put(id, {
      scope: scope, seen: store.content.within(scope), asked: NOTHING
    }) }

  // Only once, and only for keys in its range.
  pure def isWithin(request: Request, scope: Range): bool =
    request.watched.union(request.changes.removes)
      .union(request.changes.puts.keys().map(k => only(k)))
      .forall(r => scope.includes(r))
  pure def canAsk(store: Store, id: TransactionId, request: Request): bool = {
    val t = store.running.get(id)
    t.asked == NOTHING and request != NOTHING and request.isWithin(t.scope)
  }
  pure def ask(store: Store, id: TransactionId, request: Request): Store = { ...store,
    running: store.running.setBy(id, t => { ...t, asked: request }) }

  // Then everything that the transaction depends on is still true. If it watches all that
  // it has read, it has the same effect as if all of it ran now, alone. If another one
  // has changed a watched range, it cannot commit. The real store then aborts it at once.
  // Here that can take longer, which allows more and so is safe.
  pure def canCommit(store: Store, id: TransactionId): bool = {
    val t = store.running.get(id)
    t.asked != NOTHING and
      t.asked.watched.forall(r => store.content.within(r) == t.seen.within(r))
  }
  pure def commit(store: Store, id: TransactionId): Store = { ...store,
    content: store.content.apply(store.running.get(id).asked.changes),
    running: store.endIn(Set(id)),
    committed: store.committed.union(Set(id)),
  }

  // This can happen to any transaction at any time, also to one that could commit.
  pure def abort(store: Store, ids: Set[TransactionId]): Store = { ...store,
    running: store.endIn(ids), aborted: store.aborted.union(ids) }

  // Whether the store can get from the old state to the new one in one step, or stays as
  // it is.
  pure def isStep(old: Store, new: Store): bool = {
    val ids = old.running.keys()
    or {
      new == old,
      new.running.keys().exclude(ids).exists(id => and {
        not(old.committed.union(old.aborted).contains(id)),
        new == old.begin(id, new.running.get(id).scope),
      }),
      ids.intersect(new.running.keys()).exists(id => and {
        old.canAsk(id, new.running.get(id).asked),
        new == old.ask(id, new.running.get(id).asked),
      }),
      ids.exists(id => old.canCommit(id) and new == old.commit(id)),
      new == old.abort(ids.exclude(new.running.keys())),
    }
  }
}
