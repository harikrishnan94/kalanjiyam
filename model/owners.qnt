// OWNERS: which group has each shard.
//
// Simple model. It is the contract between the groups, which give their shards to each
// other, and the callers, which look for a key. For each call, it says what must be true
// before, and what is true after. It does not say how this is done. tree_refinement.qnt
// proves that the tree of shards in route.qnt keeps this contract.
//
// THE STORY
//
// There is one table. It says for each shard which group has it. The shards form a tree,
// and only its leaf shards are in the table: the ones with the records of clients. Here
// the table is always right, and everyone sees it. When a shard moves from group 1 to
// group 2, its row changes like this:
//
//   group 1 serves the shard     group: 1, isOnItsWay: false
//   group 1 releases it          group: 2, isOnItsWay: true      Callers must wait.
//   group 2 receives it          group: 2, isOnItsWay: false
//
// WHO CALLS IT
//
//   clients, and groups that    find. kalanjiyam.qnt uses it when a client begins.
//   need a key of another one
//   the groups with the shards  release, receive, split, and merge
//
// Steps 3 and 4 of a move (see README.md) change no owner. So they are no calls here.
//
// NOT IN THE CONTRACT: whether a shard on its way ever arrives. everyMoveEnds in
// tree_promises.qnt is about that.
module owners {
  import pezhai.* from "./pezhai"

  // ===== 1. WHAT A CALLER CAN SEE =====

  type GroupId = int

  type ShardOwner = {
    // The group that serves the shard. If the shard is on its way, the one that gets it.
    group: GroupId,
    // Whether the shard is on its way. Then no group serves it, and callers must wait.
    isOnItsWay: bool,
  }
  // A shard is named by its range.
  type Owners = KeyRange -> ShardOwner

  pure def shardsInService(owners: Owners): Set[KeyRange] =
    owners.keys().filter(shard => not(owners.get(shard).isOnItsWay))

  // ===== 2. THE CALL OF EVERYONE WHO NEEDS A KEY =====

  // --- FIND ---
  //
  // BEFORE  Nothing. Everyone can ask for every key at any time.
  // AFTER   Nothing changes.
  // BACK    The shard with this key, and its group: owners.get(shard).group. If the shard
  //         is on its way, the result is empty: the caller must wait, and ask again.
  //
  // Sometimes a caller must wait although a group serves the shard: in the tree, while a
  // shard above this one is on its way. This contract does not say that such a wait ends.

  pure def shardsFoundFor(owners: Owners, key: Key): Set[KeyRange] =
    shardsInService(owners).filter(shard => rangeHasKey(shard, key))

  // ===== 3. THE CALLS OF THE GROUPS =====
  //
  // A call that is not allowed changes nothing.
  //
  // Only a shard in service can be released, split, or merged. So a move that has started
  // ends before the shard changes again.

  // --- RELEASE ---
  //
  // BEFORE  The shard is in service, and newGroup is not the group that serves it.
  // AFTER   It is on its way to newGroup.
  //
  // A release to the same group makes no sense, and the tree refuses it. kalanjiyam.qnt
  // would be right also with it.

  pure def canReleaseShard(owners: Owners, shard: KeyRange, newGroup: GroupId): bool =
    shardsInService(owners).contains(shard) and owners.get(shard).group != newGroup

  pure def ownersAfterRelease(
    owners: Owners, shard: KeyRange, newGroup: GroupId
  ): Owners =
    if (not(canReleaseShard(owners, shard, newGroup))) owners
    else owners.set(shard, { group: newGroup, isOnItsWay: true })

  // --- RECEIVE ---
  //
  // BEFORE  The shard is on its way.
  // AFTER   The group that it was on its way to serves it.

  pure def canReceiveShard(owners: Owners, shard: KeyRange): bool =
    owners.keys().contains(shard) and owners.get(shard).isOnItsWay

  pure def ownersAfterReceive(owners: Owners, shard: KeyRange): Owners =
    if (not(canReceiveShard(owners, shard))) owners
    else owners.set(shard, { ...owners.get(shard), isOnItsWay: false })

  // --- SPLIT ---
  //
  // BEFORE  The shard is in service, and both parts have at least one key.
  // AFTER   The same group serves two shards in place of this one. The second one starts
  //         with the key.

  pure def canSplitShard(owners: Owners, shard: KeyRange, key: Key): bool =
    shardsInService(owners).contains(shard) and shard.begin < key and key < shard.end

  pure def ownersAfterSplit(owners: Owners, shard: KeyRange, key: Key): Owners =
    if (not(canSplitShard(owners, shard, key))) owners
    else mapWithoutKey(owners, shard)
      .put({ begin: shard.begin, end: key }, owners.get(shard))
      .put({ begin: key, end: shard.end }, owners.get(shard))

  // --- MERGE ---
  //
  // BEFORE  One group serves both shards, because a merge copies nothing between groups.
  //         The second one starts where the first one ends.
  // AFTER   This group serves one shard in place of these two.

  pure def canMergeShards(owners: Owners, first: KeyRange, second: KeyRange): bool = and {
    Set(first, second).subseteq(shardsInService(owners)),
    first.end == second.begin,
    owners.get(first).group == owners.get(second).group,
  }

  pure def ownersAfterMerge(owners: Owners, first: KeyRange, second: KeyRange): Owners =
    if (not(canMergeShards(owners, first, second))) owners
    else mapWithoutKey(mapWithoutKey(owners, first), second)
      .put({ begin: first.begin, end: second.end }, owners.get(first))
}
