// OWNERS: which group has each shard.
//
// Simple model. kalanjiyam.qnt uses it. tree_promises.qnt proves that the real way to
// find a key in route.qnt acts like this.
//
// THE STORY
//
// There is one table. It says for each shard which group has it. The shards form a tree,
// and only its leaf shards are in the table: the ones with the records of clients. Here
// the table is always right, and everyone sees it. When a shard moves from group 1 to
// group 2, its row changes like this:
//
//   group 1 serves the shard     currentGroup: 1, nextGroup: 1
//   group 1 releases it          currentGroup: 1, nextGroup: 2     Clients must wait.
//   group 2 receives it          currentGroup: 2, nextGroup: 2
//
// Steps 3 and 4 of a move (see README.md) change no owner, so they are not here.
// promises.qnt proves that the data stays right for every order of the steps here. How a
// caller finds the right group is in route.qnt and search.qnt.
module owners {
  import pezhai.* from "./pezhai"

  // ===== 1. WHAT THE DATA LOOKS LIKE =====

  type GroupId = int

  type ShardOwner = {
    // The group that has the present content.
    currentGroup: GroupId,
    // The group that gets the shard. If it is the same as currentGroup, the shard is in
    // service. If not, the shard is on its way, and clients must wait.
    nextGroup: GroupId,
  }
  // A shard is named by its range.
  type Owners = KeyRange -> ShardOwner

  // ===== 2. THE STEPS: when each one is allowed, and the table after it =====

  // Only a shard in service can be released, split, or merged. So a move that has started
  // ends before the shard changes again. This is for the callers: without it, they could
  // miss a shard (canChangeShard in route.qnt). The data would stay right.

  pure def shardsInService(owners: Owners): Set[KeyRange] =
    owners.keys().filter(shard =>
      owners.get(shard).currentGroup == owners.get(shard).nextGroup)

  // RELEASE: the current group stops serving the shard, so that newGroup can get it.
  pure def canReleaseShard(owners: Owners, shard: KeyRange, newGroup: GroupId): bool =
    shardsInService(owners).contains(shard) and owners.get(shard).currentGroup != newGroup
  pure def ownersAfterRelease(
    owners: Owners, shard: KeyRange, newGroup: GroupId
  ): Owners = owners.set(shard, { ...owners.get(shard), nextGroup: newGroup })

  // RECEIVE: the next group has the content, and starts to serve the shard.
  pure def canReceiveShard(owners: Owners, shard: KeyRange): bool =
    not(shardsInService(owners).contains(shard))
  pure def ownersAfterReceive(owners: Owners, shard: KeyRange): Owners = {
    val owner = owners.get(shard)
    owners.set(shard, { ...owner, currentGroup: owner.nextGroup })
  }

  // SPLIT: one shard becomes two. The second one starts with this key.
  pure def canSplitShard(owners: Owners, shard: KeyRange, key: Key): bool =
    shardsInService(owners).contains(shard) and shard.begin < key and key < shard.end
  pure def ownersAfterSplit(owners: Owners, shard: KeyRange, key: Key): Owners = {
    val owner = owners.get(shard)
    mapWithoutKey(owners, shard)
      .put({ begin: shard.begin, end: key }, owner)
      .put({ begin: key, end: shard.end }, owner)
  }

  // MERGE: two shards of one group, side by side, become one. Both must have the same
  // owner, because a merge copies nothing between groups. So if the first one is in
  // service, the second one is too.
  pure def canMergeShards(owners: Owners, first: KeyRange, second: KeyRange): bool = and {
    shardsInService(owners).contains(first),
    first.end == second.begin,
    owners.get(first) == owners.get(second),
  }
  pure def ownersAfterMerge(owners: Owners, first: KeyRange, second: KeyRange): Owners = {
    val owner = owners.get(first)
    mapWithoutKey(mapWithoutKey(owners, first), second)
      .put({ begin: first.begin, end: second.end }, owner)
  }

  // ===== 3. WHICH STEPS ARE ALLOWED =====

  // Each of these asks: is the new table the old one after this step for this shard?

  pure def isReleaseOf(shard: KeyRange, old: Owners, new: Owners): bool = {
    val newGroup = new.get(shard).nextGroup
    canReleaseShard(old, shard, newGroup) and
      new == ownersAfterRelease(old, shard, newGroup)
  }
  pure def isReceiveOf(shard: KeyRange, old: Owners, new: Owners): bool =
    canReceiveShard(old, shard) and new == ownersAfterReceive(old, shard)
  pure def isSplitOf(shard: KeyRange, old: Owners, new: Owners): bool =
    keysInRange(shard).exists(key =>
      canSplitShard(old, shard, key) and new == ownersAfterSplit(old, shard, key))
  pure def isMergeOf(first: KeyRange, old: Owners, new: Owners): bool =
    old.keys().exists(second =>
      canMergeShards(old, first, second) and new == ownersAfterMerge(old, first, second))

  // Whether the new table is the old one after one step of this file, or the same table.
  pure def isAllowedOwnersStep(old: Owners, new: Owners): bool = or {
    new == old,
    old.keys().exists(shard => or {
      // After a split or a merge, the new table does not have this shard any more.
      new.keys().contains(shard) and isReleaseOf(shard, old, new),
      isReceiveOf(shard, old, new),
      isSplitOf(shard, old, new),
      isMergeOf(shard, old, new),
    }),
  }
}
