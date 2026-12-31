// Simple model: how one shard moves. messages_promises.qnt proves that groups that only
// send messages act like this.
//
// A move needs two groups, and the groups above that have the ROUTE entries. Here each
// step happens at one moment, and everyone sees it. route.qnt has these steps for all
// shards of the tree. tree_promises.qnt compares the two.
module moves {
  // The type of the processes of a group. A layer can use a set or a number for them.
  type Move[processes] = {
    // The same as in owners.qnt: the group that has the content, and the one that gets
    // it. If the two are the same, this group serves the shard.
    has: int,
    gets: int,
    // The last group, if it still keeps the shard. If not, this is the same as has.
    keeps: int,
    // The present processes of each group.
    groups: int -> processes,
    // The processes in the ROUTE entry of each key of the shard.
    entries: int -> processes,
  }

  pure def isAt(move: Move[p], group: int): bool =
    move.has == group and move.gets == group
  // The last move is over. So the shard can move again, split, or merge.
  pure def isOver(move: Move[p]): bool = move.isAt(move.keeps)
  pure def isRight(move: Move[p]): bool =
    move.entries.keys().forall(k => move.entries.get(k) == move.groups.get(move.has))

  // The steps, and when each one is allowed.

  // The old group stops to serve the shard. The new one has agreed to this.
  pure def canLeave(move: Move[p], new: int): bool = move.isOver() and new != move.has
  pure def leaveFor(move: Move[p], new: int): Move[p] = { ...move, gets: new }
  // The new group has the content, and starts to serve the shard.
  pure def canArrive(move: Move[p]): bool = move.has != move.gets
  pure def arrive(move: Move[p]): Move[p] = { ...move, has: move.gets, keeps: move.has }
  // An entry gets the processes of the group that serves the shard.
  pure def canName(move: Move[p]): bool = move.has == move.gets
  pure def nameIn(move: Move[p], key: int): Move[p] =
    { ...move, entries: move.entries.set(key, move.groups.get(move.has)) }
  // The old group no longer keeps the shard. From now on, it does not know who has it.
  pure def canLetGo(move: Move[p]): bool =
    move.has == move.gets and move.keeps != move.has and move.isRight()
  pure def letGo(move: Move[p]): Move[p] = { ...move, keeps: move.has }
  // A group gets other processes. It must not take part in a move, and if it serves the
  // shard, all entries must name its present processes.
  pure def canChangeGroup(move: Move[p], group: int): bool =
    if (move.has == group) move.isOver() and move.isRight()
    else move.gets != group and move.keeps != group
  pure def changeGroup(move: Move[p], group: int, new: p): Move[p] =
    { ...move, groups: move.groups.set(group, new) }

  // Whether the shard can get from the old state to the new one in one step, or stays as
  // it is.
  pure def isMoveStep(old: Move[p], new: Move[p]): bool = or {
    new == old,
    old.canLeave(new.gets) and new == old.leaveFor(new.gets),
    old.canArrive() and new == old.arrive(),
    old.canName() and old.entries.keys().exists(k => new == old.nameIn(k)),
    old.canLetGo() and new == old.letGo(),
    old.groups.keys().exists(g =>
      old.canChangeGroup(g) and new == old.changeGroup(g, new.groups.get(g))),
  }
}
