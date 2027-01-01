// MOVES: how one shard moves from one group to another.
//
// Simple model. messages_promises.qnt proves that groups that only send messages
// (messages.qnt) act like this. tree_promises.qnt proves that route.qnt uses the same
// steps for all shards of the tree.
//
// THE STORY
//
// A caller finds a shard through its ROUTE entries. Each entry names the processes of the
// group that serves the shard. So when a shard moves, its entries must change too. A move
// from group 1 to group 2 has four steps:
//
//                           currentGroup  nextGroup  groupWithOldCopy  routeEntries
//   before                  1             1          1                 group 1
//   1. release              1             2          1                 group 1
//   2. receive              2             2          1                 group 1
//   3. update each entry    2             2          1                 group 2
//   4. delete the old copy  2             2          2                 group 2
//
// If groupWithOldCopy is the same as currentGroup, there is no old copy.
//
// Between steps 1 and 2, no group serves the shard, and callers must wait. Until step 4,
// the old group keeps its copy, so that it can tell callers where the shard is now.
//
// A move needs the two groups, and also the groups that have the ROUTE entries. Here each
// step happens at one moment, and everyone sees it.
module moves {

  // ===== 1. WHAT THE DATA LOOKS LIKE =====

  // A group is a number. The type of its processes is open: a file can use a set of
  // processes, or a number that stands for them. Below, p is this type.
  type ShardMove[processes] = {
    // The same as in owners.qnt: the group that has the content, and the group that gets
    // it. If both are the same, this group serves the shard.
    currentGroup: int,
    nextGroup: int,
    // The group that had the shard before, while it still has its old copy. If there is
    // no old copy, this is the same as currentGroup.
    groupWithOldCopy: int,
    // The present processes of each group.
    groupMembers: int -> processes,
    // For each key of the shard: the processes that its ROUTE entry names.
    routeEntries: int -> processes,
  }

  // ===== 2. QUESTIONS: these change nothing =====

  pure def isServedBy(move: ShardMove[p], group: int): bool =
    move.currentGroup == group and move.nextGroup == group

  // Whether the last move is over: all three groups are the same. So the shard is not on
  // its way, and there is no old copy. Now it can move again, split, or merge.
  pure def isMoveFinished(move: ShardMove[p]): bool =
    isServedBy(move, move.groupWithOldCopy)

  // Whether all entries name the present processes of the current group.
  pure def routeEntriesAreRight(move: ShardMove[p]): bool =
    move.routeEntries.keys().forall(key =>
      move.routeEntries.get(key) == move.groupMembers.get(move.currentGroup))

  // ===== 3. THE STEPS: when each one is allowed, and the move after it =====

  // 1. RELEASE: the old group stops serving the shard. In messages.qnt, the new group
  // must agree to it first. Nothing here shows that.
  pure def moveAllowsRelease(move: ShardMove[p], newGroup: int): bool =
    isMoveFinished(move) and newGroup != move.currentGroup
  pure def moveAfterRelease(move: ShardMove[p], newGroup: int): ShardMove[p] =
    { ...move, nextGroup: newGroup }

  // 2. RECEIVE: the new group has the content, and starts to serve the shard.
  pure def moveAllowsReceive(move: ShardMove[p]): bool =
    move.currentGroup != move.nextGroup
  pure def moveAfterReceive(move: ShardMove[p]): ShardMove[p] =
    { ...move, currentGroup: move.nextGroup, groupWithOldCopy: move.currentGroup }

  // 3. UPDATE A ROUTE ENTRY: it now names the group that serves the shard.
  pure def moveAllowsRouteUpdate(move: ShardMove[p]): bool =
    move.currentGroup == move.nextGroup
  pure def moveAfterRouteUpdate(move: ShardMove[p], key: int): ShardMove[p] = {
    val presentMembers = move.groupMembers.get(move.currentGroup)
    { ...move, routeEntries: move.routeEntries.set(key, presentMembers) }
  }

  // 4. DELETE THE OLD COPY: from now on, the old group does not know who has the shard.
  pure def moveAllowsDelete(move: ShardMove[p]): bool = and {
    move.currentGroup == move.nextGroup,
    move.groupWithOldCopy != move.currentGroup,
    routeEntriesAreRight(move),
  }
  pure def moveAfterDeletingOldCopy(move: ShardMove[p]): ShardMove[p] =
    { ...move, groupWithOldCopy: move.currentGroup }

  // MEMBER CHANGE: the processes of a group change. This is no part of a move, and the
  // group must take part in none. If the group serves the shard, the entries are old
  // after this, and must be updated. So they must be right before it. If not, they could
  // be behind by two changes, and name only processes that have left. route.qnt says that
  // only one process changes at a time.
  pure def moveAllowsMemberChange(move: ShardMove[p], group: int): bool =
    if (move.currentGroup == group) isMoveFinished(move) and routeEntriesAreRight(move)
    else move.nextGroup != group and move.groupWithOldCopy != group
  pure def moveAfterMemberChange(
    move: ShardMove[p], group: int, newMembers: p
  ): ShardMove[p] = { ...move, groupMembers: move.groupMembers.set(group, newMembers) }

  // ===== 4. WHICH STEPS ARE ALLOWED =====

  // Whether the new state is the old one after one step of this file, or the same state.
  pure def isAllowedMoveStep(old: ShardMove[p], new: ShardMove[p]): bool = or {
    new == old,
    moveAllowsRelease(old, new.nextGroup) and new == moveAfterRelease(old, new.nextGroup),
    moveAllowsReceive(old) and new == moveAfterReceive(old),
    moveAllowsRouteUpdate(old) and
      old.routeEntries.keys().exists(key => new == moveAfterRouteUpdate(old, key)),
    moveAllowsDelete(old) and new == moveAfterDeletingOldCopy(old),
    old.groupMembers.keys().exists(group => and {
      moveAllowsMemberChange(old, group),
      new == moveAfterMemberChange(old, group, new.groupMembers.get(group)),
    }),
  }
}
