// MOVES: how one shard moves from one group to another.
//
// Simple model. It is the contract of a move: for each step, it says what must be true
// before, and what is true after. It does not say how the groups agree on this.
// messages_promises.qnt proves that groups that only send messages (messages.qnt) keep
// this contract. tree_refinement.qnt proves that route.qnt uses the same steps for all
// shards of the tree.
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
// WHO CALLS IT
//
//   the old group            release, delete the old copy
//   the new group            receive
//   the group with a         update this entry
//   ROUTE entry
//   any group                member change
//   callers who look for     read a ROUTE entry, and ask a group that it names for the
//   the shard                shard. A caller is a client or a process, see search.qnt.
//
// Each step happens at one moment, and everyone sees it. Nothing happens without a call.
// Whether a move ever ends is not in this contract. For messages.qnt, everyMoveEnds in
// messages_promises.qnt proves it.
module moves {

  // ===== 1. WHAT A CALLER CAN SEE =====

  // A group is a number. The type of its processes is open, like the T of a template in
  // C++: a file can use a set of processes, or a number that stands for them. Below, p is
  // this type.
  //
  // The content of the shard is not here, because no step changes it.
  type ShardMove[processes] = {
    // The group that has the content, and the group that gets it. If both are the same,
    // this group serves the shard. If not, a caller who asks the next group must wait.
    currentGroup: int,
    nextGroup: int,
    // The group that had the shard before, while it still has its old copy. A caller who
    // asks it learns who has the shard now. If there is no old copy, this is the same as
    // currentGroup.
    groupWithOldCopy: int,
    // The present processes of each group. Only they answer for the group.
    groupMembers: int -> processes,
    // For each key of the shard: the processes that its ROUTE entry names. This is the
    // entry that a caller reads.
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

  // --- ASK A GROUP FOR THE SHARD ---
  //
  // BEFORE  Nothing. A caller can ask any group at any time.
  // AFTER   Nothing changes. The caller gets one of these answers.

  type AnswerToCaller =
      // The group serves the shard, so the caller has found it.
      ShardIsHere
      // The group has released the shard to this group, so ask there.
    | ShardWentTo(int)
      // The shard is on its way to the group.
    | ShardIsArriving
      // The group knows nothing about the shard, so read the ROUTE entry again.
    | ShardIsUnknown

  pure def answerToCaller(move: ShardMove[p], group: int): AnswerToCaller =
    if (isServedBy(move, group)) ShardIsHere
    else if (move.currentGroup == group or move.groupWithOldCopy == group)
      ShardWentTo(move.nextGroup)
    else if (move.nextGroup == group) ShardIsArriving
    else ShardIsUnknown

  // ===== 3. THE STEPS =====
  //
  // moveAllows... is BEFORE, and moveAfter... is AFTER. A step that is not allowed
  // changes nothing.

  // --- 1. RELEASE: the old group stops serving the shard ---
  //
  // BEFORE  The last move is over, and the new group is another one. In messages.qnt, the
  //         new group must agree to it first. Nothing here shows that.
  // AFTER   The shard is on its way to the new group.

  pure def moveAllowsRelease(move: ShardMove[p], newGroup: int): bool =
    isMoveFinished(move) and newGroup != move.currentGroup

  pure def moveAfterRelease(move: ShardMove[p], newGroup: int): ShardMove[p] =
    if (not(moveAllowsRelease(move, newGroup))) move
    else { ...move, nextGroup: newGroup }

  // --- 2. RECEIVE: the new group starts to serve the shard ---
  //
  // BEFORE  The shard is on its way.
  // AFTER   The new group serves the shard, and the old one still has its copy. The new
  //         group gets the content that the old one had when it released the shard.

  pure def moveAllowsReceive(move: ShardMove[p]): bool =
    move.currentGroup != move.nextGroup

  pure def moveAfterReceive(move: ShardMove[p]): ShardMove[p] =
    if (not(moveAllowsReceive(move))) move
    else { ...move, currentGroup: move.nextGroup, groupWithOldCopy: move.currentGroup }

  // --- 3. UPDATE A ROUTE ENTRY ---
  //
  // BEFORE  A group serves the shard.
  // AFTER   The entry of this key names the present processes of this group.

  pure def moveAllowsRouteUpdate(move: ShardMove[p]): bool =
    move.currentGroup == move.nextGroup

  pure def moveAfterRouteUpdate(move: ShardMove[p], key: int): ShardMove[p] =
    if (not(moveAllowsRouteUpdate(move))) move
    else {
      val presentMembers = move.groupMembers.get(move.currentGroup)
      { ...move, routeEntries: move.routeEntries.set(key, presentMembers) }
    }

  // --- 4. DELETE THE OLD COPY ---
  //
  // BEFORE  The new group serves the shard, the old one has its copy, and all entries
  //         name the new group.
  // AFTER   The old group has no copy, and does not know who has the shard.

  pure def moveAllowsDelete(move: ShardMove[p]): bool = and {
    move.currentGroup == move.nextGroup,
    move.groupWithOldCopy != move.currentGroup,
    routeEntriesAreRight(move),
  }

  pure def moveAfterDeletingOldCopy(move: ShardMove[p]): ShardMove[p] =
    if (not(moveAllowsDelete(move))) move
    else { ...move, groupWithOldCopy: move.currentGroup }

  // --- MEMBER CHANGE: the processes of a group change ---
  //
  // This is no part of a move.
  //
  // BEFORE  The group takes part in no move. If it serves the shard, all entries are
  //         right.
  // AFTER   The group has the new processes. If it serves the shard, the entries are old
  //         now, and must be updated.
  //
  // Why the entries must be right before: if not, they could be behind by two changes,
  // and name only processes that have left. route.qnt says that only one process changes
  // at a time.

  pure def moveAllowsMemberChange(move: ShardMove[p], group: int): bool =
    if (move.currentGroup == group) isMoveFinished(move) and routeEntriesAreRight(move)
    else move.nextGroup != group and move.groupWithOldCopy != group

  pure def moveAfterMemberChange(
    move: ShardMove[p], group: int, newMembers: p
  ): ShardMove[p] =
    if (not(moveAllowsMemberChange(move, group))) move
    else { ...move, groupMembers: move.groupMembers.set(group, newMembers) }
}
