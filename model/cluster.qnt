// The big model: many groups and many clients. All together act like the one store in
// store.qnt. cluster_proof.qnt has the proof.
//
// Shards move between groups, split, and merge, while clients use them. Leaders change at
// any time. A client only sees one store, in which a transaction can fail.
//
// This file uses only simple models. Each one stands for real ones, which have their own
// proofs:
//
// - group.qnt is one process group. transactions.qnt acts like it, on the list in
//   log.qnt. copies.qnt acts like that list: it has the processes and their copies.
// - owners.qnt is the table of which group has each leaf shard. finding.qnt acts like it:
//   it has the tree, the ROUTE entries, and the callers with their caches. The moves in
//   it are those of moves.qnt. messages.qnt acts like them.
//
// So there are no processes, no copies, no messages, and no higher shards here. A step of
// this file is one step of one group, or of the two that move a shard:
//
//   givesUp      The old group commits giveUp, as in transactions.qnt. Only then it sends
//                Leaves, as in messages.qnt.
//   takesOver    The new group gets Leaves, copies the content, and commits takeOver.
//
// The files rely on each other only for what has happened before. For example, a group
// takes over the content that another group has given up earlier. So there is no circle.
//
// Taken as true here:
//
// - A client can reach the group where its transaction started, also if the group has
//   changed its processes, or has no shards any more. messages.qnt needs the same.
// - Every group goes on at some time. If the new group of a move loses most of its
//   processes, nobody can use the shard until they are back. The old group cannot take it
//   back, also if it still has the content.
//
// A client cannot be sure that its transaction ever commits. If its shard moves, splits,
// or merges again and again, the transaction can be aborted each time. So whoever decides
// about these changes must leave enough time between them.
module cluster {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import group.* from "./group"
  import owners.* from "./owners"

  type Status = NotMine | Running | Committed | Aborted

  var owners: Owners
  var groups: GroupId -> Group
  // The group where each transaction started. The number of the transaction says this,
  // so everyone who knows the number knows the group. Only in the model, the numbers are
  // just 1, 2, 3, and so on.
  var startedIn: TransactionId -> GroupId

  // What a group answers to a client that asks for the status of its transaction. The
  // client must ask the group in the number, also after the shard has moved. That group
  // does not remember what it has aborted. So it says this for every number of its own
  // that it does not know.
  def statusFrom(group: GroupId, id: TransactionId): Status =
    if (startedIn.get(id) != group) NotMine
    else if (groups.get(group).running.keys().contains(id)) Running
    else if (groups.get(group).committed.contains(id)) Committed
    else Aborted
  def status(id: TransactionId): Status = statusFrom(startedIn.get(id), id)

  action groupDoes(id: GroupId, new: Group): bool = all {
    groups' = groups.set(id, new),
    owners' = owners,
    startedIn' = startedIn,
  }

  // What clients do.

  // The client finds the group for its key. While the shard is on its way, it must wait.
  // The transaction can use all keys of the shard. A read is not a step here: the group
  // answers it with what it had at this moment, which is seen in store.qnt.
  action starts(id: TransactionId, key: Key): bool = {
    nondet shard = owners.served().filter(s => s.covers(key)).oneOf()
    val group = owners.get(shard).has
    all {
      not(startedIn.keys().contains(id)),
      groups' = groups.setBy(group, g => g.begin(id, shard)),
      owners' = owners,
      startedIn' = startedIn.put(id, group),
    }
  }
  action asks(id: TransactionId, request: Request): bool = {
    val group = groups.get(startedIn.get(id))
    all {
      status(id) == Running and group.canAsk(id, request),
      groupDoes(startedIn.get(id), group.ask(id, request)),
    }
  }

  // What groups do.

  action commits(id: TransactionId): bool = {
    val group = groups.get(startedIn.get(id))
    all {
      status(id) == Running and group.canCommit(id),
      groupDoes(startedIn.get(id), group.commit(id)),
    }
  }
  // Something that the transaction depends on has changed, a new leader does not know it,
  // or the client is silent for too long. A new leader can abort many transactions at
  // once. This is the same as one after the other.
  action aborts(id: TransactionId): bool = {
    val group = groups.get(startedIn.get(id))
    all {
      status(id) == Running,
      groupDoes(startedIn.get(id), group.abort(Set(id))),
    }
  }

  // How the shards change, at any time and any number of times. No transaction goes on
  // when its shard changes.
  action changes(new: Owners, by: GroupId, old: Set[Range]): bool = all {
    owners' = new,
    groups' = groups.setBy(by, g => g.abort(g.running.keys().filter(id =>
      old.contains(g.running.get(id).scope)))),
    startedIn' = startedIn,
  }
  action givesUp(shard: Range, new: GroupId): bool = all {
    owners.canGiveUp(shard, new),
    changes(owners.giveUp(shard, new), owners.get(shard).has, Set(shard)),
  }
  // The new group copies the content.
  action takesOver(shard: Range): bool = {
    val owner = owners.get(shard)
    all {
      owners.canTakeOver(shard),
      owners' = owners.takeOver(shard),
      groups' = groups.setBy(owner.gets, g =>
        g.fill(shard, groups.get(owner.has).content.within(shard))),
      startedIn' = startedIn,
    }
  }
  action splits(shard: Range, key: Key): bool = all {
    owners.canSplit(shard, key),
    changes(owners.split(shard, key), owners.get(shard).has, Set(shard)),
  }
  action merges(first: Range, second: Range): bool = all {
    owners.canMerge(first, second),
    changes(owners.merge(first, second), owners.get(first).has, Set(first, second)),
  }
}
