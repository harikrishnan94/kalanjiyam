// Real model: the transactions of one process group. They act like group.qnt.
// transactions_proof.qnt has the proof.
//
// A client reads and writes the keys of one shard in one transaction. The leader of the
// group keeps the transaction in its memory, and only the write goes into the list of the
// group. So a new leader does not know the transactions of the last one, and they abort.
// But if the list still has the write, then the transaction commits.
//
// The list is the simple one in log.qnt. So there are no processes and no copies here.
// Before the leader starts a transaction or tells a status, it must ask a majority if it
// still leads. It need not ask before it puts something into its list: what an old leader
// puts there gets lost.
//
// The changes of the shards are in the same list. So each one has a clear place between
// the writes, and it is one step: the one that commits it. Other groups learn of a change
// only then. The leader checks everything against its whole list, also against the
// entries that wait.
//
// Three things are taken as true here. messages.qnt is about them: the group that gives
// up a shard knows who gets it, a shard arrives here only once for each move, and its
// content is what the last group had when it gave up the shard.
//
// The file has one level of the tree. The list of a real group has the shards of all its
// levels, and must keep the keys of each level apart. The content of a higher shard is
// its entries. So when it moves, no record changes, also if the ranges are the same.
//
// Not proved: how a change of the shards and a change of the processes wait in the same
// list. copies.qnt has the rule for this: the leader checks each one also against the
// other.
//
// Only in the model: opened and the snapshots in it. An implementation can compare
// versions in place of whole snapshots, and abort a transaction without need. It can also
// remove old entries from the list. But if it no longer knows a status, it must say so,
// and not that the transaction is aborted. A group must not end while a client can still
// ask it for a status.
//
// Not in the model yet: a transaction that uses more than one shard. The rules here are
// not enough for it, so an implementation must refuse it.
module transactions {
  import pezhai.* from "./pezhai"
  import log.* from "./log"
  import store.* from "./store"

  type Entry = {
    // The transaction whose write this is, or 0 for a change by the group itself.
    id: TransactionId,
    changes: Changes,
    // The shards that end with this entry, and those that start with it.
    ends: Set[Range],
    starts: Set[Range],
  }

  pure def contentAfter(entries: List[Entry]): State =
    entries.foldl(Map(), (state, e) => state.apply(e.changes))
  pure def shardsAfter(entries: List[Entry]): Set[Range] =
    entries.foldl(Set(), (shards, e) => shards.exclude(e.ends).union(e.starts))
  pure def hasWrite(entries: List[Entry], id: TransactionId): bool =
    entries.indices().exists(i => entries[i].id == id)

  var log: Log[Entry]
  // What the leader of this term knows about a transaction that it has started.
  var opened: TransactionId -> {
    term: int,
    shard: Range,
    // What the shard held when the transaction started. All its reads see this.
    seen: State,
    // Whether the client can still send its write.
    isOpen: bool,
  }

  // While a change of a shard waits, nothing else can happen to the shard.
  def isServed(shard: Range): bool = Set(log.entries, log.committedOnes())
    .forall(entries => entries.shardsAfter().contains(shard))

  // The status, as the leader tells it to a client that asks. If neither is true, the
  // transaction is aborted. A write that waits can still commit. A transaction of an
  // older leader can no longer send one.
  def isCommitted(id: TransactionId): bool = log.committedOnes().hasWrite(id)
  def isRunning(id: TransactionId): bool = not(isCommitted(id)) and
    (log.entries.hasWrite(id) or
      (opened.get(id).isOpen and opened.get(id).term == log.term))

  // What clients can ask for.

  // The number is new. No transaction ever had it, also not one of an older leader, which
  // this leader does not know. So a number can have the term and a counter in it, and
  // also the group, because the client must ask this one for the status.
  action begins(id: TransactionId): bool = {
    nondet shard = log.committedOnes().shardsAfter().filter(s => isServed(s)).oneOf()
    all {
      not(opened.keys().contains(id)),
      opened' = opened.put(id, {
        term: log.term, shard: shard, isOpen: true,
        // Not the writes that wait: they can get lost.
        seen: log.committedOnes().contentAfter().within(shard),
      }),
      log' = log,
    }
  }
  // The client sends its write to the leader that has started the transaction. Every
  // other one refuses, and so does this one if the transaction is no longer open. So a
  // message that comes twice changes nothing. The leader checks the write and puts it
  // into its list in one step. Here it is checked against the newest list. If the leader
  // is an old one, its own list can differ, but then the write gets lost in any case.
  action asks(id: TransactionId, request: Request): bool = {
    val t = opened.get(id)
    val content = log.entries.contentAfter()
    all {
      t.isOpen and request != NOTHING and request.isWithin(t.shard),
      opened' = opened.set(id, { ...t, isOpen: false }),
      log' = if (request.watched.forall(r => content.within(r) == t.seen.within(r)))
          log.give(t.term,
            { id: id, changes: request.changes, ends: Set(), starts: Set() })
        else log,
    }
  }
  // The client gives up, or the leader has not heard from it for too long.
  action ends(id: TransactionId): bool = all {
    opened.get(id).isOpen,
    opened' = opened.setBy(id, t => { ...t, isOpen: false }),
    log' = log,
  }

  // How the shards of the group change. No transaction goes on when its shard changes.
  // The writes that already wait are before the change, so they can still commit.
  action change(changes: Changes, old: Set[Range], new: Set[Range]): bool = all {
    old.forall(s => isServed(s)),
    opened' = opened.keys().mapBy(id => {
      val t = opened.get(id)
      if (old.contains(t.shard)) { ...t, isOpen: false } else t
    }),
    log' = log.give(log.term, { id: 0, changes: changes, ends: old, starts: new }),
  }
  action giveUp(shard: Range): bool = change(puts(Map()), Set(shard), Set())
  // The content comes from the group that had the shard before. It can hold less than the
  // old content that this group still has from an earlier time.
  action takeOver(shard: Range, content: State): bool = all {
    log.entries.shardsAfter().union(log.committedOnes().shardsAfter())
      .forall(s => s.keysIn().intersect(shard.keysIn()) == Set()),
    change({ removes: Set(shard), puts: content }, Set(), Set(shard)),
  }
  action split(shard: Range, key: Key): bool = all {
    shard.begin < key and key < shard.end,
    change(puts(Map()), Set(shard),
      Set({ begin: shard.begin, end: key }, { begin: key, end: shard.end })),
  }
  action merge(first: Range, second: Range): bool = all {
    first.end == second.begin,
    change(puts(Map()), Set(first, second),
      Set({ begin: first.begin, end: second.end })),
  }

  // What happens to the list. log.qnt can also commit more than one entry at once, or
  // commit some and then get a new leader. This is the same as these steps in a row.
  action commits = all {
    log.canCommitTo(log.committed + 1),
    log' = log.commitTo(log.committed + 1),
    opened' = opened,
  }
  action newLeader = all { log' = log.replaceLeader(), opened' = opened }
}
