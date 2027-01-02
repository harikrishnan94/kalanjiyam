// ROUTE: the tree of shards, and how its shards move between groups.
//
// Real model. It acts like the table in owners.qnt, and each shard moves as in moves.qnt.
// tree_refinement.qnt proves this. search.qnt says how a caller finds a key in this tree.
// tree_promises.qnt has the promises of both files.
//
// THE STORY
//
// The shards form a B+ tree. The leaf shards are on level 0, and have the records of
// clients. Each shard above them has ROUTE entries. An entry says for one key which
// processes have the next shard on the way down. The highest shard is the root. A list
// outside of the cluster says which processes have it. All entries together are the ROUTE
// table.
//
//   outside the cluster:       the root is with {1, 2, 3}
//                                          |
//   level 1    root shard for keys 1 to 4, in group 1 = {1, 2, 3}
//              key 1 -> {4, 5, 6}                 key 3 -> {1, 2, 3}
//              key 2 -> {4, 5, 6}                 key 4 -> {1, 2, 3}
//                     |                                  |
//   level 0    leaf shard for keys 1 and 2        leaf shard for keys 3 and 4
//              in group 2 = {4, 5, 6}             in group 1 = {1, 2, 3}
//
// To find key 1, a caller asks the processes of the root, and then {4, 5, 6}. Any group
// can have any shard below the root. The entries inside a shard move together with it.
// The root stays in its group, and never splits or merges. Only the members of its group
// can change.
//
// Meanwhile everything can change: shards move, split, and merge, the tree gets more or
// fewer levels, and processes join and leave. A shard moves from one group to another in
// the four steps of moves.qnt: release, receive, update the ROUTE entries, and delete the
// old copy. Between the first two, callers must wait.
//
// A group must also wait before one of its processes joins or leaves. While it waits, it
// must start no new move and agree to none. If it did, it could wait forever. The steps
// below do not enforce this. tree_promises.qnt shows that the rule is enough: each move
// ends (everyMoveEnds), and a group that keeps the rule can change its members at some
// time (everyGroupGetsToChangeMembers).
//
// TAKEN AS TRUE, because other files prove it:
//
// - A group can change its shards and its entries in one step, or its members. The leader
//   checks such a change also against earlier changes that still wait. The proof is in
//   transaction_refinement.qnt, and for the members in raft_promises.qnt.
// - A step here can depend on facts about another group. messages_promises.qnt proves
//   that groups can take the steps of moves.qnt with messages alone, also if some get
//   lost or come late. joining_promises.qnt proves the same for a process that joins.
//
// Also taken as true, without a proof: a service outside of the cluster has the list of
// the processes with the root. Every caller that starts there gets this list as it is at
// that moment.
//
// ONLY IN THE MODEL: a group is only a set of processes here. There are no transactions
// and no content, because promises.qnt proves that the data stays right for every order
// of the steps of the table in owners.qnt.
module route {
  import pezhai.* from "./pezhai"
  import owners.* from "./owners"
  import members.* from "./members"

  // ===== 1. WHAT THE DATA LOOKS LIKE =====

  // Level 0 has the leaf shards. A higher number only means nearer to the root. The
  // number of levels can differ from key to key, and change at any time.
  type Shard = { level: int, keyRange: KeyRange }

  // For one key: the next shard on the way down, and the processes of the group that has
  // it. The entry needs the level, because two shards on the way can have the same range.
  // It does not name the shard, because it must stay right when the shard splits or
  // merges.
  type RouteEntry = { level: int, processes: Set[Process] }
  type RouteEntries = Key -> RouteEntry

  // Two kinds of entries matter for a shard. The entries inside it lead to lower shards.
  // The entries that lead to it are inside the shards above.

  // What a group remembers about a shard that it has released.
  type ReleasedShard = {
    // The group that gets the shard, and the processes of that group.
    newGroup: GroupId,
    newGroupMembers: Set[Process],
    // The entries inside the shard when it was released. The new group gets these.
    entries: RouteEntries,
  }

  type Group = {
    members: Set[Process],
    // The shards that the group has, and the entries inside each. A leaf shard has none.
    shards: Shard -> RouteEntries,
    // Those of its shards that it has released. It keeps its copy of such a shard until
    // all entries that lead to the shard name the members of the new group.
    releasedShards: Shard -> ReleasedShard,
  }
  type Groups = GroupId -> Group

  // ===== 2. THE STATE: everything that can change =====

  var groups: Groups

  // The list outside of the cluster: the level of the root, and the processes that have
  // it.
  var rootEntry: RouteEntry

  // ===== 3. QUESTIONS ABOUT THE STATE: these change nothing =====

  // --- Which group has which shard ---

  pure def shardsWithKey(someShards: Set[Shard], key: Key): Set[Shard] =
    someShards.filter(shard => rangeHasKey(shard.keyRange, key))

  pure def shardsServedBy(allGroups: Groups, id: GroupId): Set[Shard] =
    allGroups.get(id).shards.keys().exclude(allGroups.get(id).releasedShards.keys())

  // The shards that another group has released for this one, and that this one has not
  // received yet.
  pure def shardsArrivingAt(allGroups: Groups, id: GroupId): Set[Shard] = {
    val releasedForThisGroup = allGroups.keys().map(oldId => {
      val released = allGroups.get(oldId).releasedShards
      released.keys().filter(shard => released.get(shard).newGroup == id)
    }).flatten()
    releasedForThisGroup.exclude(allGroups.get(id).shards.keys())
  }

  def allServedShards: Set[Shard] =
    groups.keys().map(id => shardsServedBy(groups, id)).flatten()

  def groupServing(shard: Shard): GroupId =
    // Goes through all groups and keeps the one that serves the shard. 0 if none does.
    groups.keys().fold(0, (found, id) =>
      if (shardsServedBy(groups, id).contains(shard)) id else found)

  // The groups that have released the shard, and have not deleted their copy. There is at
  // most one. Until the new group receives the shard, this is the only copy.
  def groupsThatReleased(shard: Shard): Set[GroupId] =
    groups.keys().filter(id => groups.get(id).releasedShards.keys().contains(shard))

  // The shards of this group that no other group has received.
  def shardsStillWith(id: GroupId): Set[Shard] =
    groups.get(id).shards.keys().filter(shard => or {
      shardsServedBy(groups, id).contains(shard),
      not(allServedShards.contains(shard)),
    })

  def isRootShard(shard: Shard): bool = shard.level == rootEntry.level

  // --- Entries ---

  // The entries inside this shard. Only for a shard that a group serves.
  def entriesInside(shard: Shard): RouteEntries =
    groups.get(groupServing(shard)).shards.get(shard)

  // What an entry for this shard must say while this group serves it.
  def correctEntry(shard: Shard, id: GroupId): RouteEntry =
    { level: shard.level, processes: groups.get(id).members }

  // Whether the entries that lead to this shard, for all of its keys, name this group.
  // They are inside the shards above it. For the root, it is the list outside of the
  // cluster.
  def entriesPointTo(shard: Shard, id: GroupId): bool = {
    def hasCorrectEntry(upperId, key) =
      shardsWithKey(shardsStillWith(upperId), key).exists(upper => and {
        upper.level > shard.level,
        groups.get(upperId).shards.get(upper).get(key) == correctEntry(shard, id),
      })
    if (isRootShard(shard)) rootEntry == correctEntry(shard, id)
    else keysInRange(shard.keyRange).forall(key =>
      groups.keys().exists(upperId => hasCorrectEntry(upperId, key)))
  }

  // --- What is allowed ---

  // Whether the shard can be released, split, or merged. Its last move must be over.
  // Without this, callers could miss a shard.
  def canChangeShard(shard: Shard): bool =
    allServedShards.contains(shard) and groupsThatReleased(shard) == Set()

  def canDeleteOldCopy(shard: Shard, oldId: GroupId): bool =
    entriesPointTo(shard, groups.get(oldId).releasedShards.get(shard).newGroup)

  // The group has released no shard, and waits for none. It can still be the new group of
  // a move whose old copy is not deleted yet. canChangeMembers checks that too.
  def givesAndAwaitsNoShard(id: GroupId): bool =
    groups.get(id).releasedShards == Map() and shardsArrivingAt(groups, id) == Set()

  // Whether a process can join or leave this group. All entries that lead to its shards
  // must name its present members, also the list outside if it has the root. And every
  // move that it takes part in must be over, because the other group remembers its
  // members too. Without this, callers could get only processes that have left.
  def canChangeMembers(id: GroupId): bool = and {
    givesAndAwaitsNoShard(id),
    shardsServedBy(groups, id).forall(shard => and {
      entriesPointTo(shard, id),
      groupsThatReleased(shard) == Set(),
    }),
  }

  // ===== 4. WHAT CAN HAPPEN: each action is one step =====

  // One group gets a new state. All else stays as it is.
  action replaceGroup(id: GroupId, newState: Group): bool = all {
    groups' = groups.set(id, newState),
    rootEntry' = rootEntry,
  }

  // What release, split, and merge have in common: a group changes some of its shards.
  // The root never moves, splits, or merges.
  action groupChangesShards(
    id: GroupId, changedShards: Set[Shard], newState: Group
  ): bool = all {
    changedShards.forall(shard => canChangeShard(shard) and not(isRootShard(shard))),
    replaceGroup(id, newState),
  }

  // --- The four steps of a move ---

  // Step 1: RELEASE
  //
  // WHO    the group that serves the shard
  // WHAT   stops serving it, and remembers which group gets it
  // WHEN   the last move of the shard is over, and the shard is not the root
  // NOTE   The new group must agree first. This file does not show that, but messages.qnt
  //        does.
  action oldGroupReleasesShard(shard: Shard, newId: GroupId): bool = {
    val oldId = groupServing(shard)
    val oldGroup = groups.get(oldId)
    val released = {
      newGroup: newId,
      newGroupMembers: groups.get(newId).members,
      entries: entriesInside(shard),
    }
    all {
      oldId != newId,
      groupChangesShards(oldId, Set(shard),
        { ...oldGroup, releasedShards: oldGroup.releasedShards.put(shard, released) }),
    }
  }

  // Step 2: RECEIVE
  //
  // WHO    the group that gets the shard
  // WHAT   copies the content and the entries, and starts to serve the shard
  // WHEN   the old group has released the shard for it
  // NOTE   Nothing uses the entries in the old copy from now on. So the model empties
  //        them there, and the checker has fewer states.
  action newGroupReceivesShard(shard: Shard): bool = {
    nondet oldId = groupsThatReleased(shard).oneOf()
    val oldGroup = groups.get(oldId)
    val released = oldGroup.releasedShards.get(shard)
    val newId = released.newGroup
    val newGroup = groups.get(newId)
    val newGroupAfter =
      { ...newGroup, shards: newGroup.shards.put(shard, released.entries) }
    val oldGroupAfter = { ...oldGroup,
      shards: oldGroup.shards.set(shard, Map()),
      releasedShards: oldGroup.releasedShards.set(shard, { ...released, entries: Map() }),
    }
    all {
      shardsArrivingAt(groups, newId).contains(shard),
      groups' = groups.set(newId, newGroupAfter).set(oldId, oldGroupAfter),
      rootEntry' = rootEntry,
    }
  }

  // Step 3: UPDATE A ROUTE ENTRY
  //
  // WHO    the group that serves the shard above, because the new group asks for it. For
  //        the root, the service outside of the cluster does this.
  // WHAT   the entry of this key gets the present members of the group that serves the
  //        shard
  // WHEN   the entry is for this level, and does not have them yet
  // NOTE   This waits while the shard directly above is on its way.
  action routeEntryIsUpdated(shard: Shard, key: Key): bool = {
    val correct = correctEntry(shard, groupServing(shard))
    if (isRootShard(shard)) all {
      rootEntry != correct,
      rootEntry' = correct,
      groups' = groups,
    } else {
      nondet upper = shardsWithKey(allServedShards, key).filter(candidate => and {
        candidate.level > shard.level,
        entriesInside(candidate).get(key).level == shard.level,
        entriesInside(candidate).get(key) != correct,
      }).oneOf()
      val upperId = groupServing(upper)
      val upperGroup = groups.get(upperId)
      val newEntries = entriesInside(upper).set(key, correct)
      replaceGroup(upperId,
        { ...upperGroup, shards: upperGroup.shards.set(upper, newEntries) })
    }
  }

  // Step 4: DELETE THE OLD COPY
  //
  // WHO    the group that has released the shard
  // WHAT   deletes its copy. From now on, it does not know who has the shard.
  // WHEN   all entries that lead to the shard name the new group
  action oldGroupDeletesCopy(shard: Shard): bool = {
    nondet oldId = groupsThatReleased(shard).oneOf()
    val oldGroup = groups.get(oldId)
    all {
      canDeleteOldCopy(shard, oldId),
      replaceGroup(oldId, { ...oldGroup,
        shards: mapWithoutKey(oldGroup.shards, shard),
        releasedShards: mapWithoutKey(oldGroup.releasedShards, shard),
      }),
    }
  }

  // --- Split and merge ---

  // Both happen inside of one group. So the entries above stay right: they name the
  // processes, and not the shard.

  pure def entriesInRange(entries: RouteEntries, keyRange: KeyRange): RouteEntries =
    entries.keys().filter(key => rangeHasKey(keyRange, key))
      .mapBy(key => entries.get(key))

  // WHO    the group that serves the shard
  // WHAT   cuts it into two shards. The second one starts with this key.
  // WHEN   the last move of the shard is over, and the shard is not the root
  action groupSplitsShard(shard: Shard, splitKey: Key): bool = {
    val id = groupServing(shard)
    val group = groups.get(id)
    val firstRange = { begin: shard.keyRange.begin, end: splitKey }
    val secondRange = { begin: splitKey, end: shard.keyRange.end }
    val newShards = mapWithoutKey(group.shards, shard)
      .put({ ...shard, keyRange: firstRange },
        entriesInRange(entriesInside(shard), firstRange))
      .put({ ...shard, keyRange: secondRange },
        entriesInRange(entriesInside(shard), secondRange))
    all {
      shard.keyRange.begin < splitKey and splitKey < shard.keyRange.end,
      groupChangesShards(id, Set(shard), { ...group, shards: newShards }),
    }
  }

  // WHO    the group that serves both shards
  // WHAT   makes one shard of them
  // WHEN   they are on the same level, the second one starts where the first one ends,
  //        the last move of each is over, and none of them is the root
  action groupMergesShards(first: Shard, second: Shard): bool = {
    val id = groupServing(first)
    val group = groups.get(id)
    val mergedRange = { begin: first.keyRange.begin, end: second.keyRange.end }
    val mergedEntries = mergeMaps(entriesInside(first), entriesInside(second))
    val newShards = mapWithoutKey(mapWithoutKey(group.shards, first), second)
      .put({ ...first, keyRange: mergedRange }, mergedEntries)
    all {
      first.level == second.level and first.keyRange.end == second.keyRange.begin,
      groupServing(first) == groupServing(second),
      groupChangesShards(id, Set(first, second), { ...group, shards: newShards }),
    }
  }

  // --- More or fewer levels ---

  // WHO    a group that serves, for each key of the new shard, the next shard above it
  // WHAT   puts a new shard between two levels. The entries for its keys go from the
  //        shards above into the new shard. The shards above now have entries for the new
  //        shard.
  // NOTE   The group does this alone, because it has all of these shards.
  action groupAddsTreeLevel(newShard: Shard): bool = {
    val coveredKeys = keysInRange(newShard.keyRange)
    // The shards of a group whose entry for this key goes past the new level.
    def shardsThatSkipLevel(id, key) =
      shardsWithKey(shardsServedBy(groups, id), key).filter(upper => and {
        upper.level > newShard.level,
        groups.get(id).shards.get(upper).get(key).level < newShard.level,
      })
    nondet groupId = groups.keys().filter(id =>
      coveredKeys.forall(key => shardsThatSkipLevel(id, key) != Set())).oneOf()
    val group = groups.get(groupId)
    val entryForNewShard = correctEntry(newShard, groupId)
    // One entry after this step. If it has skipped the new level, it now leads to the new
    // shard. If not, it stays as it is.
    def entryAfter(upper, key) = {
      val hasSkippedLevel =
        coveredKeys.contains(key) and shardsThatSkipLevel(groupId, key).contains(upper)
      if (hasSkippedLevel) entryForNewShard else group.shards.get(upper).get(key)
    }
    val shardsAfter = group.shards.keys().mapBy(upper =>
      group.shards.get(upper).keys().mapBy(key => entryAfter(upper, key)))
    // The new shard gets the entries that have skipped its level. For each key, exactly
    // one shard above has such an entry. The fold only takes it out of the set. Its start
    // value is never used.
    val newShardEntries = coveredKeys.mapBy(key =>
      shardsThatSkipLevel(groupId, key).fold(entryForNewShard, (_, upper) =>
        group.shards.get(upper).get(key)))
    replaceGroup(groupId,
      { ...group, shards: shardsAfter.put(newShard, newShardEntries) })
  }

  // WHO    the group that serves this shard and also, for each of its keys, the next
  //        shard above it
  // WHAT   removes the shard. Its entries go into the shards above.
  // WHEN   it is not a leaf shard, and its last move is over
  action groupRemovesTreeLevel(shard: Shard): bool = {
    val id = groupServing(shard)
    val group = groups.get(id)
    def hasEntryForShard(upper, key) = and {
      rangeHasKey(shard.keyRange, key),
      group.shards.get(upper).keys().contains(key),
      group.shards.get(upper).get(key) == correctEntry(shard, id),
    }
    val newShards = mapWithoutKey(group.shards, shard).keys().mapBy(upper => {
      val entries = group.shards.get(upper)
      entries.keys().mapBy(key =>
        if (hasEntryForShard(upper, key)) entriesInside(shard).get(key)
        else entries.get(key))
    })
    all {
      shard.level > 0,
      groupsThatReleased(shard) == Set(),
      keysInRange(shard.keyRange).forall(key =>
        shardsServedBy(groups, id).exists(upper => hasEntryForShard(upper, key))),
      replaceGroup(id, { ...group, shards: newShards }),
    }
  }

  // --- Member changes ---

  // WHO    one process, and this group
  // WHAT   the process leaves if it is a member. If not, it joins.
  // WHEN   canChangeMembers allows it. The last member cannot leave, and a process joins
  //        only if members.qnt allows it: it must be in no group.
  action processJoinsOrLeaves(id: GroupId, process: Process): bool = {
    val group = groups.get(id)
    val isMember = group.members.contains(process)
    // The members of all groups, as members.qnt has them. This starts with an empty map,
    // and adds one group after the other.
    val membersBefore = groups.keys().fold(Map(), (found, otherId) =>
      mergeMaps(found, groups.get(otherId).members.mapBy(_ => otherId)))
    val membersAfter = if (isMember) membersAfterLeave(membersBefore, id, process)
      else membersAfterJoin(membersBefore, id, process)
    all {
      if (isMember) group.members != Set(process) else canJoin(membersBefore, process),
      canChangeMembers(id),
      replaceGroup(id, { ...group, members: membersOf(membersAfter, id) }),
    }
  }
}
