// TREE REFINEMENT: the tree of shards keeps the contract of the simple table.
//
// Proof that compares route.qnt and search.qnt with owners.qnt, and each shard of the
// tree with moves.qnt. tree_promises.qnt is about the real tree alone. The steps of the
// tree are the same there. So tree_five there and tree_table_five here go through the
// same number of states.
//
// WHY WE NEED IT
//
// kalanjiyam.qnt uses the simple table in place of the tree. This is right only if the
// tree keeps the contract of the table: what can never happen with the table can never
// happen with the tree.
//
// Also, a group in route.qnt sees the other groups at once. Real groups send messages.
// messages_promises.qnt proves that they can take the steps of moves.qnt in this way. So
// here we show that the tree needs no other steps.
//
// HOW THE PROOF WORKS
//
// The checker runs the tree and two simple models side by side, with the same calls. Each
// step of the tree is a whole call, so the simple models take it in the same step:
//
//   step of the tree               owners.qnt           moves.qnt
//   a leaf shard is released       release              release
//   a leaf shard is received       receive              receive
//   the same for a higher shard    ( nothing changes )  release, receive
//   a ROUTE entry is updated       ( nothing changes )  route update of the shard below
//   an old copy is deleted         ( nothing changes )  delete
//   a process joins or leaves      ( nothing changes )  member change, for all shards
//   a shard splits, two merge      split, merge, for    new shards, each without a move
//                                  leaf shards only
//   one level more, or less        ( nothing changes )  a new shard without a move, or
//                                                       one shard less
//
// A call that the contract does not allow changes nothing in the simple models. But it
// changes the tree. So then they look different, and a promise fails.
//
// WHAT IT DOES NOT SHOW
//
// It does not show that the tree accepts each call that the contracts allow. The root
// never moves, for example. That moves end is in tree_promises.qnt (everyMoveEnds).
//
// A caller can have to wait also while a group serves its leaf shard, if a shard above is
// on its way. The contract allows this.
//
// The sizes of each proof are at the end.
module tree_refinement {
  import pezhai.* from "./pezhai"
  import owners.* from "./owners"
  import moves.* from "./moves"
  import route.* from "./route"
  import search.* from "./search"
  // The sizes and the start. Without the export, the proofs at the end could not set
  // the sizes.
  import tree_start.* from "./tree_promises"
  export tree_start.*

  // ===== 1. THE SIMPLE MODELS THAT RUN BESIDE THE TREE =====

  // The table of the leaf shards.
  var simpleOwners: Owners

  // The last move of each shard, on all levels.
  var simpleMoves: Shard -> ShardMove[Set[Process]]

  // ===== 2. WHAT THE TREE LOOKS LIKE FROM OUTSIDE =====

  // The group that has released the shard, and still keeps its copy. 0 if there is none.
  def oldGroupOf(shard: Shard): GroupId =
    // The set has at most one group. This takes it out of the set.
    groupsThatReleased(shard).fold(0, (_, id) => id)

  // The group that has the present content, and the group that gets the shard. If a group
  // serves the shard, both are this group.
  def currentGroupOf(shard: Shard): GroupId =
    if (allServedShards.contains(shard)) groupServing(shard) else oldGroupOf(shard)
  def nextGroupOf(shard: Shard): GroupId =
    if (allServedShards.contains(shard)) groupServing(shard)
    else groups.get(oldGroupOf(shard)).releasedShards.get(shard).newGroup

  // The table in owners.qnt that the tree looks like. It has only the leaf shards.
  def treeAsOwners: Owners = {
    val leafShards = allServedShards.union(allReleasedShards).filter(s => s.level == 0)
    leafShards.map(shard => shard.keyRange).mapBy(keyRange => {
      val shard = { level: 0, keyRange: keyRange }
      { group: nextGroupOf(shard), isOnItsWay: not(allServedShards.contains(shard)) }
    })
  }

  // The lowest shard above this level that has the key. Not for the level of the root.
  def shardAbove(level: int, key: Key): Shard = {
    val rootShard = { level: rootEntry.level, keyRange: ALL_KEYS }
    // Goes through all shards above, and keeps the lowest one.
    shardsWithKey(groups.keys().map(id => shardsStillWith(id)).flatten(), key)
      .filter(upper => upper.level > level)
      .fold(rootShard, (lowest, upper) =>
        if (upper.level < lowest.level) upper else lowest)
  }

  // The entry of this key that leads to the shard: the one in the lowest shard above it.
  // For the root, it is the list outside of the cluster.
  def entryAbove(shard: Shard, key: Key): RouteEntry =
    if (isRootShard(shard)) rootEntry
    else {
      val upper = shardAbove(shard.level, key)
      groups.get(currentGroupOf(upper)).shards.get(upper).get(key)
    }

  // The move in moves.qnt that each shard looks like.
  def treeAsMoves: Shard -> ShardMove[Set[Process]] =
    allServedShards.union(allReleasedShards).mapBy(shard => {
      val isReceived = allServedShards.contains(shard) and oldGroupOf(shard) != 0
      {
        currentGroup: currentGroupOf(shard),
        nextGroup: nextGroupOf(shard),
        groupWithOldCopy: if (isReceived) oldGroupOf(shard) else currentGroupOf(shard),
        groupMembers: groups.keys().mapBy(id => groups.get(id).members),
        routeEntries:
          keysInRange(shard.keyRange).mapBy(key => entryAbove(shard, key).processes),
      }
    })

  // ===== 3. THE PROMISES: true after every step =====

  // BEFORE and AFTER of owners.qnt: nobody can tell the tree from the simple table. So
  // each step of the tree is the call of the contract that the table got, or none.
  val everyStepIsAnOwnersStep = treeAsOwners == simpleOwners

  // Core promises a1 and b10:
  // What a caller gets back. It can ask any group for any shard, because any cache can
  // lead there. The group must answer what moves.qnt says, see answerToCaller. For a leaf
  // shard, the answer must also be the one of FIND in owners.qnt.
  val everyAnswerIsRight = keysInRange(ALL_KEYS).forall(key => groups.keys().forall(id =>
    shardsWithKey(simpleMoves.keys(), key).forall(shard => {
      val isKnown = shardsKnownBy(groups, id, key, rootEntry.level).contains(shard)
      val searchBefore = searchFromRoot(rootEntry)
      val isLeaf = shard.level == 0
      // The caller gets this entry, and asks there next.
      def answersWith(entry) = isKnown and
        searchesAfterAnswer(groups, id, shard, key, searchBefore) ==
          Set({ ...searchBefore, nextEntry: entry })
      // The caller gets no entry: it has found the key, or must wait.
      def endsTheSearch = isKnown and
        searchesAfterAnswer(groups, id, shard, key, searchBefore) == Set()
      match answerToCaller(simpleMoves.get(shard), id) {
        | ShardIsHere =>
            if (isLeaf) and {
              endsTheSearch,
              shardsFoundFor(simpleOwners, key) == Set(shard.keyRange),
              simpleOwners.get(shard.keyRange).group == id,
            }
            else answersWith(entryForNextShard(shard, key))
        | ShardWentTo(newId) => answersWith(
            { level: shard.level, processes: groups.get(newId).members })
        | ShardIsArriving => and {
            endsTheSearch,
            isLeaf implies and {
              shardsFoundFor(simpleOwners, key) == Set(),
              simpleOwners.get(shard.keyRange).group == id,
            },
          }
        | ShardIsUnknown => not(isKnown)
      }
    })))

  // The entry of this key for the next shard below this one, as moves.qnt has it.
  def entryForNextShard(shard: Shard, key: Key): RouteEntry = {
    val lowerShards =
      shardsWithKey(simpleMoves.keys(), key).filter(lower => lower.level < shard.level)
    // Goes through all shards below, and keeps the highest one.
    val below = lowerShards.fold({ level: 0, keyRange: ALL_KEYS }, (highest, lower) =>
      if (lower.level >= highest.level) lower else highest)
    { level: below.level, processes: simpleMoves.get(below).routeEntries.get(key) }
  }

  // BEFORE and AFTER of moves.qnt, for each shard.
  val everyStepIsAMoveStep = treeAsMoves == simpleMoves

  // Both files give the same answer to these questions: is the last move over, to which
  // groups can the shard be released, can it be received, can its entries be updated, can
  // the old copy be deleted, and do the moves allow a member change? So no BEFORE in
  // moves.qnt is too weak. The comparison above cannot show this.
  //
  // In three cases, route.qnt is stricter. The root never moves. The update of an entry
  // waits while the shard above is on its way. And a process cannot leave if it is the
  // last one, or join if it is in another group.
  val movesAllowTheSameSteps = and {
    simpleMoves.keys().forall(shard => {
      val move = simpleMoves.get(shard)
      val isArriving =
        groups.keys().exists(id => shardsArrivingAt(groups, id).contains(shard))
      and {
        canChangeShard(shard) == isMoveFinished(move),
        groups.keys().forall(newId => moveAllowsRelease(move, newId) ==
          (canChangeShard(shard) and newId != groupServing(shard))),
        isArriving == moveAllowsReceive(move),
        allServedShards.contains(shard) == moveAllowsRouteUpdate(move),
        groupsThatReleased(shard).forall(oldId =>
          canDeleteOldCopy(shard, oldId) == moveAllowsDelete(move)),
      }
    }),
    groups.keys().forall(id => canChangeMembers(id) ==
      simpleMoves.keys().forall(shard =>
        moveAllowsMemberChange(simpleMoves.get(shard), id))),
  }

  val allPromisesHold = and {
    everyStepIsAnOwnersStep, everyAnswerIsRight, everyStepIsAMoveStep,
    movesAllowTheSameSteps,
  }

  // ===== 4. WHAT THE SIMPLE MODELS DO IN A STEP =====

  // A call of owners.qnt. Only the leaf shards are in the table. So for a higher shard,
  // nothing changes.
  action ownersChange(shard: Shard, ownersAfter: Owners): bool =
    simpleOwners' = if (shard.level == 0) ownersAfter else simpleOwners

  // A step of moves.qnt for one shard.
  action moveChanges(shard: Shard, moveAfter: ShardMove[Set[Process]]): bool =
    simpleMoves' = simpleMoves.set(shard, moveAfter)

  // The move of a new shard in this group: there is none, and all its entries are right.
  def finishedMove(id: GroupId, keyRange: KeyRange): ShardMove[Set[Process]] = {
    currentGroup: id, nextGroup: id, groupWithOldCopy: id,
    groupMembers: groups.keys().mapBy(each => groups.get(each).members),
    routeEntries: keysInRange(keyRange).mapBy(_ => groups.get(id).members),
  }

  // New shards in place of old ones, by a split or a merge. This is no step of moves.qnt.
  // The last move of each old shard must be over, and all must be in one group. A new
  // shard gets the entries of the old ones. After a member change, they can still be
  // wrong.
  action movesAreReplaced(oldShards: Set[Shard], newShards: Set[Shard]): bool = {
    val oldMoves = oldShards.map(shard => simpleMoves.get(shard))
    val isAllowed = oldMoves.forall(move => oldMoves.forall(other =>
      isMoveFinished(move) and isServedBy(other, move.currentGroup)))
    val entries = oldMoves.fold(Map(), (merged, move) =>
      mergeMaps(merged, move.routeEntries))
    val newMoves = tuples(oldMoves, newShards).map(((move, shard)) => (shard, { ...move,
      routeEntries: entries.keys().filter(key => rangeHasKey(shard.keyRange, key))
        .mapBy(key => entries.get(key)),
    })).setToMap()
    val others = simpleMoves.keys().exclude(oldShards)
    simpleMoves' = if (not(isAllowed)) simpleMoves
      else mergeMaps(others.mapBy(shard => simpleMoves.get(shard)), newMoves)
  }

  // ===== 5. THE STEPS: all side by side =====

  action start = all {
    treeStarts,
    simpleOwners' = Map(ALL_KEYS -> { group: 1, isOnItsWay: false }),
    simpleMoves' = Set(0, ROOT_LEVEL).map(level => { level: level, keyRange: ALL_KEYS })
      .mapBy(_ => {
        currentGroup: 1, nextGroup: 1, groupWithOldCopy: 1, groupMembers: FIRST_MEMBERS,
        routeEntries: keysInRange(ALL_KEYS).mapBy(_ => FIRST_MEMBERS.get(1)),
      }),
  }

  // These are all steps of tree_promises.qnt.
  action step = any {
    shardMoves,
    shardsSplitOrMerge,
    treeLevelsChange,
    membersChange,
  }

  // The four steps of a move.
  action shardMoves = {
    nondet shard = simpleMoves.keys().oneOf()
    val move = simpleMoves.get(shard)
    any {
      {
        nondet newId = groups.keys().oneOf()
        all {
          allServedShards.contains(shard),
          oldGroupReleasesShard(shard, newId),
          ownersChange(shard, ownersAfterRelease(simpleOwners, shard.keyRange, newId)),
          moveChanges(shard, moveAfterRelease(move, newId)),
        }
      },
      all {
        newGroupReceivesShard(shard),
        ownersChange(shard, ownersAfterReceive(simpleOwners, shard.keyRange)),
        moveChanges(shard, moveAfterReceive(move)),
      },
      {
        nondet key = keysInRange(shard.keyRange).oneOf()
        all {
          allServedShards.contains(shard),
          routeEntryIsUpdated(shard, key),
          simpleOwners' = simpleOwners,
          moveChanges(shard, moveAfterRouteUpdate(move, key)),
        }
      },
      all {
        oldGroupDeletesCopy(shard),
        simpleOwners' = simpleOwners,
        moveChanges(shard, moveAfterDeletingOldCopy(move)),
      },
    }
  }

  action shardsSplitOrMerge = {
    nondet shard = allServedShards.oneOf()
    val keyRange = shard.keyRange
    any {
      {
        nondet key = keysInRange(keyRange).oneOf()
        all {
          groupSplitsShard(shard, key),
          ownersChange(shard, ownersAfterSplit(simpleOwners, keyRange, key)),
          movesAreReplaced(Set(shard), Set(
            { ...shard, keyRange: { begin: keyRange.begin, end: key } },
            { ...shard, keyRange: { begin: key, end: keyRange.end } })),
        }
      },
      {
        nondet second = allServedShards.oneOf()
        all {
          groupMergesShards(shard, second),
          ownersChange(shard,
            ownersAfterMerge(simpleOwners, keyRange, second.keyRange)),
          movesAreReplaced(Set(shard, second), Set(
            { ...shard, keyRange: { begin: keyRange.begin, end: second.keyRange.end } })),
        }
      },
    }
  }

  // The shards below get their entries from another shard now, but with the same content.
  // So their moves do not change.
  action treeLevelsChange = any {
    {
      nondet begin = keysInRange(ALL_KEYS).oneOf()
      nondet end = keysInRange(ALL_KEYS).map(key => key + 1).oneOf()
      nondet level = 1.to(MIDDLE_LEVELS).oneOf()
      val newShard = { level: level, keyRange: { begin: begin, end: end } }
      // The group with the shard above adds the level.
      val id = groupServing(shardAbove(level, begin))
      all {
        begin < end,
        groupAddsTreeLevel(newShard),
        simpleOwners' = simpleOwners,
        simpleMoves' = simpleMoves.put(newShard, finishedMove(id, newShard.keyRange)),
      }
    },
    {
      nondet shard = allServedShards.oneOf()
      all {
        groupRemovesTreeLevel(shard),
        simpleOwners' = simpleOwners,
        simpleMoves' =
          if (isMoveFinished(simpleMoves.get(shard))) mapWithoutKey(simpleMoves, shard)
          else simpleMoves,
      }
    },
  }

  // For the move of each shard, this is a member change of the same group.
  action membersChange = {
    nondet id = groups.keys().oneOf()
    nondet process = ALL_PROCESSES.oneOf()
    val members = groups.get(id).members
    val newMembers = if (members.contains(process)) members.exclude(Set(process))
      else members.union(Set(process))
    all {
      processJoinsOrLeaves(id, process),
      simpleOwners' = simpleOwners,
      simpleMoves' = simpleMoves.keys().mapBy(shard =>
        moveAfterMemberChange(simpleMoves.get(shard), id, newMembers)),
    }
  }
}

// ===== 6. THE PROOFS: each one goes through every case for its sizes =====

// 5 processes join and leave 2 groups, for one key.
module tree_table_five {
  import tree_refinement(
    KEY_COUNT = 1, MIDDLE_LEVELS = 0,
    FIRST_MEMBERS = Map(1 -> Set(1, 2, 3), 2 -> Set(4)), FREE_PROCESSES = Set(5)
  ).*
}

// 4 processes join and leave 2 groups, and the tree has 2 or 3 levels.
module tree_table_all {
  import tree_refinement(
    KEY_COUNT = 1, MIDDLE_LEVELS = 1,
    FIRST_MEMBERS = Map(1 -> Set(1, 2), 2 -> Set(3)), FREE_PROCESSES = Set(4)
  ).*
}

// Up to 3 leaf shards, in 3 groups.
module tree_table_shards {
  import tree_refinement(
    KEY_COUNT = 3, MIDDLE_LEVELS = 0,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE_PROCESSES = Set()
  ).*
}

// 2 or 3 levels, which can differ between the 2 keys, in 2 groups.
module tree_table_levels {
  import tree_refinement(
    KEY_COUNT = 2, MIDDLE_LEVELS = 1,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2)), FREE_PROCESSES = Set()
  ).*
}
