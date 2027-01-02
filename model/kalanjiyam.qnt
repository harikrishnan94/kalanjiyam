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
// This file uses only simple models. So each group here is the contract in group.qnt, and
// not a real group. Each simple model stands for real ones, and a proof shows that the
// real ones act like it:
//
// simple model  real model       what the real one adds            proof
// ------------  ---------------  --------------------------------  ----------------------
// group.qnt     transaction.qnt  a leader, and entries that wait   transaction_refinement
// log.qnt       raft.qnt         processes, each with a log        raft_promises
// owners.qnt    route.qnt,       a tree of shards, ROUTE entries,  tree_refinement
//               search.qnt       and callers with a cache
// moves.qnt     messages.qnt     messages that can get lost        messages_promises
// members.qnt   joining.qnt      messages that can get lost        joining_promises
//
// Some real models use simple ones too: transaction.qnt uses log.qnt, and route.qnt uses
// members.qnt. tree_refinement.qnt also shows that each shard in route.qnt moves as in
// moves.qnt.
//
// So there are no processes, logs, messages, or higher shards of the tree in this file. A
// step here is one step of one group, or of the two groups that move a shard:
//
//   oldGroupReleasesShard   In the old group, the entry of groupReleasesShard in
//                           transaction.qnt is visible. Only then the group sends
//                           ShardReleased of messages.qnt.
//   newGroupReceivesShard   The new group has got ShardReleased and has copied the
//                           content. Then, in the new group, the entry of
//                           groupReceivesShard in transaction.qnt is visible.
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
// - The ROUTE entries of a group never change a key that clients use. So this file does
//   not have them. transaction.qnt says how: each stored key starts with the level of its
//   shard.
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

  // ===== 1. THE STATE: everything that can change =====

  // Which group has each shard.
  var owners: Owners

  // Each group, as its callers see it.
  var groups: GroupId -> Group

  // The content of each shard that is on its way. The old group has released it, and the
  // new one has not received it yet. In a real system, the old group keeps this content
  // until the new one has copied it.
  var contentOnItsWay: KeyRange -> KeyValues

  // The group in which each transaction began. In a real system, the id of the
  // transaction says this, so everyone who knows the id knows the group. Only in the
  // model, the ids are just 1, 2, 3, and so on.
  var groupOfTransaction: TransactionId -> GroupId

  // ===== 2. WHAT A CLIENT CAN ASK =====

  // The client must ask the group in which the transaction began, also after the shard
  // has moved to another group. A real group must keep the ids of its committed
  // transactions. It need not keep the aborted ones: if an id is its own, and is not
  // running and not committed, it is aborted.
  def statusOf(id: TransactionId): Status =
    statusIn(groups.get(groupOfTransaction.get(id)).store, id)

  // ===== 3. WHAT HAPPENS TO A TRANSACTION: each action is one step =====

  // Part of other actions: only this group changes, and all else stays as it is.
  action replaceGroup(groupId: GroupId, newState: Group): bool = all {
    groups' = groups.set(groupId, newState),
    owners' = owners,
    contentOnItsWay' = contentOnItsWay,
    groupOfTransaction' = groupOfTransaction,
  }

  // WHO    a client that wants to use this key
  // WHAT   finds the group that serves the key, and begins a transaction there. The
  //        transaction can use all keys of the shard.
  // WHEN   the shard is in service. While it is on its way, the client must wait.
  // NOTE   A read is not a step here. The group answers it from the snapshot, which the
  //        transaction gets now.
  action clientBeginsTransaction(id: TransactionId, key: Key): bool = {
    // If the client must wait, this set is empty. Then the step cannot happen.
    nondet shard = shardsFoundFor(owners, key).oneOf()
    val groupId = owners.get(shard).group
    all {
      not(groupOfTransaction.keys().contains(id)),
      groups' = groups.set(groupId, groupAfterBegin(groups.get(groupId), id, shard)),
      owners' = owners,
      contentOnItsWay' = contentOnItsWay,
      groupOfTransaction' = groupOfTransaction.put(id, groupId),
    }
  }

  // WHO    the client of this transaction
  // WHAT   sends its writes and its watched ranges. The group commits the transaction, or
  //        aborts it if a watched range has changed.
  // WHEN   the transaction still runs, and the request uses only keys of the shard
  action clientCommitsTransaction(id: TransactionId, request: CommitRequest): bool = {
    val groupId = groupOfTransaction.get(id)
    val group = groups.get(groupId)
    all {
      canCommit(group.store, id, request),
      replaceGroup(groupId, groupAfterCommit(group, id, request)),
    }
  }

  // WHO    the group in which the transaction began
  // WHAT   aborts it, and writes nothing
  // WHEN   at any time. In a real system, there is a reason: a new leader does not know
  //        the transaction, or the client is silent for too long.
  // NOTE   A new leader can abort many transactions at once. This is the same as one
  //        after the other.
  action groupAbortsTransaction(id: TransactionId): bool = {
    val groupId = groupOfTransaction.get(id)
    all {
      statusOf(id) == Running,
      replaceGroup(groupId, groupAfterAbort(groups.get(groupId), Set(id))),
    }
  }

  // ===== 4. WHAT HAPPENS TO A SHARD: at any time, any number of times =====

  // Each step here aborts all running transactions on the shards that change, see
  // group.qnt. In a real group, a write that is already in the log commits before the
  // shard changes. Here that is clientCommitsTransaction, as a step before this one.
  //
  // A move has four steps, see README.md. Only the first two are here. Step 3 updates
  // ROUTE entries, and this file has none. Step 4 deletes the old copy, and nobody reads
  // that one.

  // Step 1: RELEASE
  //
  // WHO    the group that serves the shard
  // WHAT   stops serving it
  // WHEN   the shard is in service, and the new group is another one
  action oldGroupReleasesShard(shard: KeyRange, newGroup: GroupId): bool = {
    val groupId = owners.get(shard).group
    val group = groups.get(groupId)
    all {
      canReleaseShard(owners, shard, newGroup),
      owners' = ownersAfterRelease(owners, shard, newGroup),
      groups' = groups.set(groupId, groupAfterRelease(group, shard)),
      contentOnItsWay' =
        contentOnItsWay.put(shard, contentInRange(group.store.content, shard)),
      groupOfTransaction' = groupOfTransaction,
    }
  }

  // Step 2: RECEIVE
  //
  // WHO    the group that gets the shard
  // WHAT   copies the content, and starts to serve the shard
  // WHEN   the old group has released the shard
  action newGroupReceivesShard(shard: KeyRange): bool = {
    val groupId = owners.get(shard).group
    val group = groups.get(groupId)
    all {
      canReceiveShard(owners, shard),
      owners' = ownersAfterReceive(owners, shard),
      groups' = groups.set(groupId,
        groupAfterReceive(group, shard, contentOnItsWay.get(shard))),
      contentOnItsWay' = mapWithoutKey(contentOnItsWay, shard),
      groupOfTransaction' = groupOfTransaction,
    }
  }

  // WHO    the group that serves the shard
  // WHAT   makes two shards of it. The second one starts with this key.
  // WHEN   the shard is in service, and both parts have at least one key
  action groupSplitsShard(shard: KeyRange, key: Key): bool = {
    val groupId = owners.get(shard).group
    all {
      canSplitShard(owners, shard, key),
      owners' = ownersAfterSplit(owners, shard, key),
      groups' = groups.set(groupId, groupAfterSplit(groups.get(groupId), shard, key)),
      contentOnItsWay' = contentOnItsWay,
      groupOfTransaction' = groupOfTransaction,
    }
  }

  // WHO    the group that serves both shards
  // WHAT   makes one shard of them
  // WHEN   both are in service, and the second one starts where the first one ends
  action groupMergesShards(first: KeyRange, second: KeyRange): bool = {
    val groupId = owners.get(first).group
    all {
      canMergeShards(owners, first, second),
      owners' = ownersAfterMerge(owners, first, second),
      groups' = groups.set(groupId, groupAfterMerge(groups.get(groupId), first, second)),
      contentOnItsWay' = contentOnItsWay,
      groupOfTransaction' = groupOfTransaction,
    }
  }
}
