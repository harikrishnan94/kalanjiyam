// KALANJIYAM: many groups and many clients, working together as one store.
//
// The big model. Read store.qnt, group.qnt, and owners.qnt first. promises.qnt proves
// that it acts like the one store in store.qnt.
//
// THE STORY
//
// Kalanjiyam is a key-value store on many machines. Each machine runs a process, and a
// few processes form a group. All keys together are cut into ranges. Each range is a
// shard, and one group serves it. A client reads and writes the keys of one shard in a
// transaction.
//
//   shard with keys 1 to 4  --->  group 1     A client that wants key 3 uses a
//   shard with keys 5 to 9  --->  group 2     transaction in group 1.
//
// Meanwhile, shards move between groups, split, and merge, and leaders change. A client
// must notice nothing of this. It sees only one store, in which a transaction can fail.
//
// HOW THE FILES FIT TOGETHER
//
// This file uses only simple models. Each simple model stands for real ones, and a proof
// shows that the real ones act like it:
//
//   simple model  real model        what the real one adds           proof
//   ------------  ---------------   ------------------------------   --------------------
//   group.qnt     transaction.qnt   a leader, and entries that wait  transaction_promises
//   log.qnt       raft.qnt          processes, each with a log       raft_promises
//   owners.qnt    route.qnt,        a tree of shards, ROUTE entries, tree_promises
//                 search.qnt        and callers with a cache
//   moves.qnt     messages.qnt      messages that can get lost       messages_promises
//
// transaction.qnt uses log.qnt. tree_promises.qnt also shows that the moves of shards in
// route.qnt are those of moves.qnt. joining.qnt has no simple model: it is about the
// messages when a process joins a group, and joining_promises.qnt is its proof.
//
// So there are no processes, logs, messages, or higher shards of the tree in this file. A
// step here is one step of one group, or of the two groups that move a shard:
//
//   oldGroupReleasesShard   The old group commits groupReleasesShard of transaction.qnt.
//                           Only then it sends ShardReleased of messages.qnt.
//   newGroupReceivesShard   The new group gets ShardReleased, copies the content, and
//                           commits groupReceivesShard of transaction.qnt.
//
// The files rely on each other only for what has happened before. For example, a group
// receives the content that another group has released earlier. So there is no circle.
//
// TAKEN AS TRUE
//
// - A client can reach the group where its transaction began, also if the members of this
//   group have changed, or if it has no shards any more. messages.qnt needs the same.
// - Every group goes on at some time. If the new group of a move loses most of its
//   processes, nobody can use the shard until they are back. The old group cannot take it
//   back, also if it still has the content.
//
// NOT PROMISED
//
// A client cannot be sure that its transaction ever commits. If its shard moves, splits,
// or merges again and again, the transaction can abort each time. So whoever decides
// about these changes must leave enough time between them.
module kalanjiyam {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import group.* from "./group"
  import owners.* from "./owners"

  // ===== 1. WHAT THE DATA LOOKS LIKE =====

  // What a client can hear when it asks a group for the status of a transaction. NotMine:
  // the transaction did not begin in this group.
  type Status = NotMine | Running | Committed | Aborted

  // ===== 2. THE STATE: everything that can change =====

  // Which group has each shard.
  var owners: Owners

  // The content and the transactions of each group.
  var groups: GroupId -> Group

  // The group in which each transaction began. In a real system, the id of the
  // transaction says this, so everyone who knows the id knows the group. Only in the
  // model, the ids are just 1, 2, 3, and so on.
  var groupOfTransaction: TransactionId -> GroupId

  // ===== 3. QUESTIONS ABOUT THE STATE: these change nothing =====

  // What this group answers when a client asks for the status of its transaction. A real
  // group must keep the ids of its committed transactions. It need not keep the aborted
  // ones: if an id is its own, and is not running and not committed, it is aborted.
  def statusAnsweredBy(groupId: GroupId, id: TransactionId): Status = {
    val group = groups.get(groupId)
    if (groupOfTransaction.get(id) != groupId) NotMine
    else if (group.runningTransactions.keys().contains(id)) Running
    else if (group.committedIds.contains(id)) Committed
    else Aborted
  }

  // The client must ask the group in which the transaction began, also after the shard
  // has moved to another group.
  def statusOf(id: TransactionId): Status =
    statusAnsweredBy(groupOfTransaction.get(id), id)

  // ===== 4. WHAT CLIENTS DO: each action is one step =====

  // Part of other actions: only this group changes, and all else stays as it is.
  action replaceGroup(groupId: GroupId, newState: Group): bool = all {
    groups' = groups.set(groupId, newState),
    owners' = owners,
    groupOfTransaction' = groupOfTransaction,
  }

  // WHO    a client that wants to use this key
  // WHAT   finds the group that serves the key, and begins a transaction there. The
  //        transaction can use all keys of the shard.
  // WHEN   the shard is in service. While it is on its way, the client must wait.
  // NOTE   A read is not a step here. The group answers it from the snapshot, which the
  //        transaction gets now.
  action clientBeginsTransaction(id: TransactionId, key: Key): bool = {
    // If no shard in service has the key, this set is empty. Then the step cannot happen.
    nondet shard =
      shardsInService(owners).filter(candidate => rangeHasKey(candidate, key)).oneOf()
    val groupId = owners.get(shard).currentGroup
    all {
      not(groupOfTransaction.keys().contains(id)),
      groups' = groups.set(groupId, storeAfterBegin(groups.get(groupId), id, shard)),
      owners' = owners,
      groupOfTransaction' = groupOfTransaction.put(id, groupId),
    }
  }

  // WHO    the client of this transaction
  // WHAT   sends its writes and its watched ranges, and asks the group to commit
  // WHEN   the transaction still runs, the client has not asked before, and the request
  //        uses only keys of the shard
  action clientRequestsCommit(id: TransactionId, request: CommitRequest): bool = {
    val groupId = groupOfTransaction.get(id)
    val group = groups.get(groupId)
    all {
      statusOf(id) == Running,
      canRequestCommit(group, id, request),
      replaceGroup(groupId, storeAfterRequest(group, id, request)),
    }
  }

  // ===== 5. WHAT GROUPS DO WITH A TRANSACTION =====

  // WHO    the group in which the transaction began
  // WHAT   commits it, and writes its whole batch
  // WHEN   the client has asked for it, and no watched range has changed
  action groupCommitsTransaction(id: TransactionId): bool = {
    val groupId = groupOfTransaction.get(id)
    val group = groups.get(groupId)
    all {
      statusOf(id) == Running,
      canCommit(group, id),
      replaceGroup(groupId, storeAfterCommit(group, id)),
    }
  }

  // WHO    the group in which the transaction began
  // WHAT   aborts it, and writes nothing
  // WHEN   at any time. In a real system, there is a reason: a watched range has changed,
  //        a new leader does not know the transaction, or the client is silent for too
  //        long.
  // NOTE   A new leader can abort many transactions at once. This is the same as one
  //        after the other.
  action groupAbortsTransaction(id: TransactionId): bool = {
    val groupId = groupOfTransaction.get(id)
    all {
      statusOf(id) == Running,
      replaceGroup(groupId, storeAfterAbort(groups.get(groupId), Set(id))),
    }
  }

  // ===== 6. WHAT GROUPS DO WITH THEIR SHARDS: at any time, any number of times =====

  // Part of the actions below: the table of the owners changes, and this group aborts all
  // running transactions on the shards that change, also if they have asked to commit. In
  // a real group, a write that is already in the log commits before the shard changes.
  // Here that is groupCommitsTransaction, as a step before this one.
  action changeOwnersAndAbort(
    newOwners: Owners, groupId: GroupId, changedShards: Set[KeyRange]
  ): bool = {
    val group = groups.get(groupId)
    val interruptedIds = group.runningTransactions.keys().filter(id =>
      changedShards.contains(group.runningTransactions.get(id).allowedRange))
    all {
      owners' = newOwners,
      groups' = groups.set(groupId, storeAfterAbort(group, interruptedIds)),
      groupOfTransaction' = groupOfTransaction,
    }
  }

  // A move has four steps, see README.md. Only the first two are here. Step 3 updates
  // ROUTE entries, and this file has none. Step 4 deletes the old copy. Nobody reads it,
  // so this file just keeps it.

  // Step 1: RELEASE
  //
  // WHO    the group that serves the shard
  // WHAT   stops serving it, and aborts all transactions on it
  // WHEN   the shard is in service, and the new group is another one
  action oldGroupReleasesShard(shard: KeyRange, newGroup: GroupId): bool = all {
    canReleaseShard(owners, shard, newGroup),
    changeOwnersAndAbort(ownersAfterRelease(owners, shard, newGroup),
      owners.get(shard).currentGroup, Set(shard)),
  }

  // Step 2: RECEIVE
  //
  // WHO    the group that gets the shard
  // WHAT   copies the content from the old group, and starts to serve the shard
  // WHEN   the old group has released the shard
  action newGroupReceivesShard(shard: KeyRange): bool = {
    val owner = owners.get(shard)
    val oldGroup = groups.get(owner.currentGroup)
    val newGroup = groups.get(owner.nextGroup)
    val shardContent = contentInRange(oldGroup.content, shard)
    all {
      canReceiveShard(owners, shard),
      owners' = ownersAfterReceive(owners, shard),
      groups' = groups.set(owner.nextGroup,
        groupAfterReceivingShard(newGroup, shard, shardContent)),
      groupOfTransaction' = groupOfTransaction,
    }
  }

  // WHO    the group that serves the shard
  // WHAT   makes two shards of it, and aborts all transactions on it. The second shard
  //        starts with this key.
  // WHEN   the shard is in service, and both parts have at least one key
  action groupSplitsShard(shard: KeyRange, key: Key): bool = all {
    canSplitShard(owners, shard, key),
    changeOwnersAndAbort(ownersAfterSplit(owners, shard, key),
      owners.get(shard).currentGroup, Set(shard)),
  }

  // WHO    the group that serves both shards
  // WHAT   makes one shard of them, and aborts all transactions on both
  // WHEN   both are in service, and the second one starts where the first one ends
  action groupMergesShards(first: KeyRange, second: KeyRange): bool = all {
    canMergeShards(owners, first, second),
    changeOwnersAndAbort(ownersAfterMerge(owners, first, second),
      owners.get(first).currentGroup, Set(first, second)),
  }
}
