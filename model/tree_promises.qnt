// TREE PROMISES: a caller finds every key while the tree of shards changes.
//
// Proof for route.qnt and search.qnt. It shows that they act like the table in
// owners.qnt, and that each shard moves as in moves.qnt. The sizes of each proof are at
// the end.
//
// HOW THE PROOF WORKS
//
// The checker starts with one tree: group 1 has all shards. Then it takes every possible
// step again and again, until it finds no new state. In each state, it checks the
// promises in section 4. It also lets a caller with any cache search for each key.
module tree_promises {
  import pezhai.* from "./pezhai"
  import owners.* from "./owners"
  import moves.* from "./moves"
  import route.* from "./route"
  import search.* from "./search"

  // ===== 1. THE SIZES: each proof at the end sets them =====

  // The keys are 1 up to this number.
  const KEY_COUNT: int
  // How many levels the tree can have between the root and the leaves.
  const MIDDLE_LEVELS: int
  // The members of each group at the start.
  const FIRST_MEMBERS: GroupId -> Set[Process]
  // These are in no group at the start, and can join one.
  const FREE_PROCESSES: Set[Process]
  // Whether the proof also compares each step with owners.qnt and moves.qnt. This makes
  // more states, so only the smaller proofs do it.
  const COMPARE: bool

  pure val ALL_KEYS: KeyRange = { begin: 1, end: KEY_COUNT + 1 }
  pure val ALL_PROCESSES = FIRST_MEMBERS.keys().map(id => FIRST_MEMBERS.get(id)).flatten()
    .union(FREE_PROCESSES)
  pure val ROOT_LEVEL = MIDDLE_LEVELS + 1

  // ===== 2. WHAT THE PROOF REMEMBERS =====

  // What the simple models looked like one step before, if COMPARE is true. A promise
  // compares this with how they look now.
  var stateBefore: { owners: Owners, moves: Shard -> ShardMove[Set[Process]] }

  // ===== 3. WHAT THE TREE LOOKS LIKE FROM OUTSIDE =====

  // The shards that a group has released, and still keeps a copy of.
  def allReleasedShards: Set[Shard] =
    groups.keys().map(id => groups.get(id).releasedShards.keys()).flatten()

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
  def asSimpleOwners: Owners = {
    val leafShards = allServedShards.union(allReleasedShards).filter(s => s.level == 0)
    leafShards.map(shard => shard.keyRange).mapBy(keyRange => {
      val shard = { level: 0, keyRange: keyRange }
      { currentGroup: currentGroupOf(shard), nextGroup: nextGroupOf(shard) }
    })
  }

  // The entry of this key that leads to the shard: the one in the lowest shard above it.
  // For the root, it is the list outside of the cluster.
  def entryAbove(shard: Shard, key: Key): RouteEntry = {
    // The entry for this key in each shard above, together with the level of that shard.
    val candidates = groups.keys().map(id => {
      val shardsOfGroup = groups.get(id).shards
      shardsWithKey(shardsStillWith(id), key)
        .filter(upper => upper.level > shard.level)
        .map(upper => { level: upper.level, entry: shardsOfGroup.get(upper).get(key) })
    }).flatten()
    // The list outside counts as one level above the root. So it is used only if no shard
    // is above this one.
    val fromOutside = { level: rootEntry.level + 1, entry: rootEntry }
    // Goes through all of them, and keeps the lowest one.
    val lowest = candidates.fold(fromOutside, (best, candidate) =>
      if (candidate.level < best.level) candidate else best)
    lowest.entry
  }

  // The move in moves.qnt that this shard looks like.
  def asSimpleMove(shard: Shard): ShardMove[Set[Process]] = {
    val isReceived = allServedShards.contains(shard) and oldGroupOf(shard) != 0
    {
      currentGroup: currentGroupOf(shard),
      nextGroup: nextGroupOf(shard),
      groupWithOldCopy: if (isReceived) oldGroupOf(shard) else currentGroupOf(shard),
      groupMembers: groups.keys().mapBy(id => groups.get(id).members),
      routeEntries:
        keysInRange(shard.keyRange).mapBy(key => entryAbove(shard, key).processes),
    }
  }
  def asSimpleMoves: Shard -> ShardMove[Set[Process]] =
    allServedShards.union(allReleasedShards).mapBy(shard => asSimpleMove(shard))

  // ===== 4. THE PROMISES =====

  // Each step is one that owners.qnt allows. So kalanjiyam.qnt can use the simple table
  // in place of the tree.
  val everyStepIsAnOwnersStep =
    COMPARE implies isAllowedOwnersStep(stateBefore.owners, asSimpleOwners)

  // Each step of a shard is one that moves.qnt allows, and a new shard starts without a
  // move. Also, both files give the same answer to these questions: is the last move
  // over, can the shard be received, can the old copy be deleted, and do the moves allow
  // a member change? So groups can take these steps with messages alone, as
  // messages_promises.qnt shows.
  //
  // In three cases, route.qnt is stricter. The root never moves. The update of an entry
  // waits while the shard above is on its way. And a process cannot leave if it is the
  // last one, or join if it is in another group.
  val everyStepIsAMoveStep = COMPARE implies {
    val movesNow = asSimpleMoves
    and {
      movesNow.keys().forall(shard =>
        if (stateBefore.moves.keys().contains(shard))
          isAllowedMoveStep(stateBefore.moves.get(shard), movesNow.get(shard))
        else isMoveFinished(movesNow.get(shard))),
      movesNow.keys().forall(shard => {
        val move = movesNow.get(shard)
        val isArriving =
          groups.keys().exists(id => shardsArrivingAt(groups, id).contains(shard))
        and {
          canChangeShard(shard) == isMoveFinished(move),
          isArriving == moveAllowsReceive(move),
          groupsThatReleased(shard).forall(oldId =>
            canDeleteOldCopy(shard, oldId) == moveAllowsDelete(move)),
        }
      }),
      groups.keys().forall(id => canChangeMembers(id) ==
        movesNow.keys().forall(shard => moveAllowsMemberChange(movesNow.get(shard), id))),
    }
  }

  // On each level, at most one served shard has a key, and one group serves it. At most
  // one group keeps an old copy with this key. Each key always has a leaf shard. No
  // process is in two groups. So two groups never change the same key.
  val everyShardHasOneGroup = and {
    tuples(keysInRange(ALL_KEYS), 0.to(rootEntry.level)).forall(((key, level)) => {
      val served = tuples(groups.keys(), shardsWithKey(allServedShards, key))
        .filter(((id, shard)) =>
          shard.level == level and shardsServedBy(groups, id).contains(shard))
      val releasedOnLevel = groups.keys().filter(id =>
        shardsWithKey(groups.get(id).releasedShards.keys(), key)
          .exists(shard => shard.level == level))
      and {
        served.size() <= 1 and releasedOnLevel.size() <= 1,
        level == 0 implies served != Set() or releasedOnLevel != Set(),
      }
    }),
    tuples(groups.keys(), groups.keys()).forall(((first, second)) =>
      first == second or
        groups.get(first).members.intersect(groups.get(second).members) == Set()),
  }

  // A caller finds the group that serves its key, or one that tells it to wait. This is
  // true whatever is in its own cache and in all others.
  //
  // It is also bounded. The caller follows at most two entries that lead only to wrong
  // groups. Then it goes from the root to the leaf, and follows at most two entries for
  // each shard below the root. Here the tree stays as it is during the whole search. If
  // it changes, the caller may have to start from the root again.
  val everyCallerCanFindItsKey = keysInRange(ALL_KEYS).forall(key => {
    val firstSearches = Set(searchFromRoot(rootEntry))
      .union(searchesFromCache(rootEntry, ALL_PROCESSES, false))
    val shardsOnTheWay =
      groups.keys().map(id => shardsWithKey(shardsStillWith(id), key)).flatten().size()
    // 2 steps for wrong entries, 1 for the root, and 2 for each shard below the root.
    val mostSteps = 2 + 1 + 2 * (shardsOnTheWay - 1)
    // Takes all possible steps of all searches together, this many times. A search that
    // has found the group, or must wait, has no next step. So an empty set at the end
    // means that all searches are over.
    val searchesAtTheEnd = 1.to(mostSteps).fold(firstSearches, (searches, _) =>
      searches.map(search =>
        possibleNextSearches(rootEntry, groups, ALL_PROCESSES, key, search)).flatten())
    searchesAtTheEnd == Set()
  })

  // A group tells a caller to wait for a shard only while no group serves the shard.
  val callersWaitOnlyIfNoGroupServes = groups.keys().forall(id =>
    shardsArrivingAt(groups, id).intersect(allServedShards) == Set())

  val allPromisesHold = and {
    everyStepIsAnOwnersStep, everyStepIsAMoveStep, everyShardHasOneGroup,
    everyCallerCanFindItsKey, callersWaitOnlyIfNoGroupServes,
  }

  // --- What happens at some time ---

  // These promises are about a whole run, and not about one state. They are only for a
  // tree with one key, so with one shard on each level.

  // Both take this as true: on each level, a step of a move that is possible again and
  // again happens at some time.
  temporal possibleMoveStepsHappen = 0.to(ROOT_LEVEL).forall(level =>
    strongFair(moveGoesOn(level), (groups, rootEntry)))

  // Every move of a shard ends, and then all entries that lead to the shard are right.
  temporal everyMoveEnds = possibleMoveStepsHappen implies
    0.to(ROOT_LEVEL).forall(level => always(eventually(and {
      allReleasedShards.forall(shard => shard.level != level),
      allServedShards.forall(shard =>
        shard.level == level implies entriesPointTo(shard, groupServing(shard))),
    })))

  // Once a group starts no new moves and agrees to none, a process can join or leave it
  // at some time. This is more than everyMoveEnds says, because the group needs all of
  // its entries to be right at the same moment.
  temporal everyGroupGetsToChangeMembers = possibleMoveStepsHappen implies
    FIRST_MEMBERS.keys().forall(id =>
      eventually(always(givesAndAwaitsNoShard(id))) implies
        always(eventually(canChangeMembers(id))))

  // ===== 5. THE STEPS THAT THE CHECKER TRIES =====

  // Group 1 has all shards: the root, and one leaf shard. Every other tree comes from
  // this one, because shards split and move.
  action start = {
    pure val rootShard = { level: ROOT_LEVEL, keyRange: ALL_KEYS }
    pure val leafShard = { level: 0, keyRange: ALL_KEYS }
    pure val rootEntries =
      keysInRange(ALL_KEYS).mapBy(_ => { level: 0, processes: FIRST_MEMBERS.get(1) })
    all {
      groups' = FIRST_MEMBERS.keys().mapBy(id => {
        members: FIRST_MEMBERS.get(id),
        shards: if (id == 1) Map(rootShard -> rootEntries, leafShard -> Map()) else Map(),
        releasedShards: Map(),
      }),
      rootEntry' = { level: ROOT_LEVEL, processes: FIRST_MEMBERS.get(1) },
      stateBefore' = {
        owners: Map(ALL_KEYS -> { currentGroup: 1, nextGroup: 1 }), moves: Map()
      },
    }
  }

  action remembersState = stateBefore' =
    if (COMPARE) { owners: asSimpleOwners, moves: asSimpleMoves } else stateBefore

  // Any step of route.qnt.
  action step = all {
    remembersState,
    any {
      {
        nondet shard = allReleasedShards.oneOf()
        any { newGroupReceivesShard(shard), oldGroupDeletesCopy(shard) }
      },
      servedShardChanges,
      {
        nondet begin = keysInRange(ALL_KEYS).oneOf()
        nondet end = keysInRange(ALL_KEYS).map(key => key + 1).oneOf()
        nondet level = 1.to(MIDDLE_LEVELS).oneOf()
        all {
          begin < end,
          groupAddsTreeLevel({ level: level, keyRange: { begin: begin, end: end } }),
        }
      },
      {
        nondet id = groups.keys().oneOf()
        nondet process = ALL_PROCESSES.oneOf()
        processJoinsOrLeaves(id, process)
      },
    },
  }
  action servedShardChanges = {
    nondet shard = allServedShards.oneOf()
    any {
      {
        nondet newId = groups.keys().oneOf()
        oldGroupReleasesShard(shard, newId)
      },
      {
        nondet key = keysInRange(shard.keyRange).oneOf()
        any { routeEntryIsUpdated(shard, key), groupSplitsShard(shard, key) }
      },
      {
        nondet second = allServedShards.oneOf()
        groupMergesShards(shard, second)
      },
      groupRemovesTreeLevel(shard),
    }
  }

  // Any step that brings the move of a shard on this level nearer to its end. It is only
  // for the two promises about a whole run.
  action moveGoesOn(level: int): bool = {
    nondet shard = allReleasedShards.union(allServedShards)
      .filter(someShard => someShard.level == level).oneOf()
    nondet key = keysInRange(shard.keyRange).oneOf()
    all {
      remembersState,
      any {
        newGroupReceivesShard(shard),
        oldGroupDeletesCopy(shard),
        all { allServedShards.contains(shard), routeEntryIsUpdated(shard, key) },
      },
    }
  }
}

// ===== 6. THE PROOFS: each one goes through every case for its sizes =====
//
// A caller changes nothing. So what is true for one caller is true for any number of
// them.

// Up to 4 leaf shards below the root, in 3 groups.
module tree_shards {
  import tree_promises(
    KEY_COUNT = 4, MIDDLE_LEVELS = 0, COMPARE = false,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE_PROCESSES = Set()
  ).*
}

// 2 or 3 levels, which can differ between the 2 keys, in 3 groups.
module tree_levels {
  import tree_promises(
    KEY_COUNT = 2, MIDDLE_LEVELS = 1, COMPARE = false,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE_PROCESSES = Set()
  ).*
}

// Up to 4 levels, and 2 shards on each level but the highest, in 2 groups.
module tree_deep {
  import tree_promises(
    KEY_COUNT = 2, MIDDLE_LEVELS = 2, COMPARE = false,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2)), FREE_PROCESSES = Set()
  ).*
}

// Up to 5 levels for one key, in 3 groups.
module tree_five_levels {
  import tree_promises(
    KEY_COUNT = 1, MIDDLE_LEVELS = 3, COMPARE = false,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE_PROCESSES = Set()
  ).*
}

// 4 processes join and leave 2 groups, any number of times.
module tree_processes {
  import tree_promises(
    KEY_COUNT = 2, MIDDLE_LEVELS = 0, COMPARE = false,
    FIRST_MEMBERS = Map(1 -> Set(1, 2), 2 -> Set(3)), FREE_PROCESSES = Set(4)
  ).*
}

// 5 processes join and leave 2 groups, for one key. Also compares each step with the
// simple models.
module tree_five {
  import tree_promises(
    KEY_COUNT = 1, MIDDLE_LEVELS = 0, COMPARE = true,
    FIRST_MEMBERS = Map(1 -> Set(1, 2, 3), 2 -> Set(4)), FREE_PROCESSES = Set(5)
  ).*
}

// 4 processes join and leave 2 groups, and the tree has 2 or 3 levels. Also compares each
// step with the simple models.
module tree_all {
  import tree_promises(
    KEY_COUNT = 1, MIDDLE_LEVELS = 1, COMPARE = true,
    FIRST_MEMBERS = Map(1 -> Set(1, 2), 2 -> Set(3)), FREE_PROCESSES = Set(4)
  ).*
}

// The same tree, to show that every move ends, and that every group gets to change its
// members.
module tree_ends {
  import tree_promises(
    KEY_COUNT = 1, MIDDLE_LEVELS = 1, COMPARE = false,
    FIRST_MEMBERS = Map(1 -> Set(1, 2), 2 -> Set(3)), FREE_PROCESSES = Set(4)
  ).*
}

// 4 processes join and leave 3 groups, and the tree has 2 or 3 levels.
module tree_groups {
  import tree_promises(
    KEY_COUNT = 1, MIDDLE_LEVELS = 1, COMPARE = false,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE_PROCESSES = Set(4)
  ).*
}

// Up to 3 leaf shards, in 3 groups. Also compares each step with the simple models.
module tree_table_shards {
  import tree_promises(
    KEY_COUNT = 3, MIDDLE_LEVELS = 0, COMPARE = true,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE_PROCESSES = Set()
  ).*
}

// 2 or 3 levels, which can differ between the 2 keys, in 2 groups. Also compares each
// step with the simple models.
module tree_table_levels {
  import tree_promises(
    KEY_COUNT = 2, MIDDLE_LEVELS = 1, COMPARE = true,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2)), FREE_PROCESSES = Set()
  ).*
}
