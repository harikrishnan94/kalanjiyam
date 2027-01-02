// TREE PROMISES: a caller finds every key while the tree of shards changes.
//
// Proof for route.qnt and search.qnt. It is about the real tree alone.
// tree_refinement.qnt proves that the tree keeps the contract in owners.qnt. The sizes of
// each proof are at the end.
//
// HOW THE PROOF WORKS
//
// The checker starts with one tree: group 1 has all shards. Then it takes every possible
// step again and again, until it finds no new state. In each state, it checks the
// promises in section 2. It also lets a caller with any cache search for each key.

// ===== 1. THE SIZES AND THE START: tree_refinement.qnt uses them too =====

module tree_start {
  import pezhai.* from "./pezhai"
  import owners.* from "./owners"
  import route.* from "./route"

  // --- The sizes: each proof sets them ---

  // The keys are 1 up to this number.
  const KEY_COUNT: int
  // How many levels the tree can have between the root and the leaves.
  const MIDDLE_LEVELS: int
  // The members of each group at the start.
  const FIRST_MEMBERS: GroupId -> Set[Process]
  // These are in no group at the start, and can join one.
  const FREE_PROCESSES: Set[Process]

  pure val ALL_KEYS: KeyRange = { begin: 1, end: KEY_COUNT + 1 }
  pure val ALL_PROCESSES = FIRST_MEMBERS.keys().map(id => FIRST_MEMBERS.get(id)).flatten()
    .union(FREE_PROCESSES)
  pure val ROOT_LEVEL = MIDDLE_LEVELS + 1

  // --- A question about the tree ---

  // The shards that a group has released, and still keeps a copy of.
  def allReleasedShards: Set[Shard] =
    groups.keys().map(id => groups.get(id).releasedShards.keys()).flatten()

  // --- The start ---

  // Group 1 has all shards: the root, and one leaf shard. Every other tree comes from
  // this one, because shards split and move.
  action treeStarts = {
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
    }
  }
}

module tree_promises {
  import pezhai.* from "./pezhai"
  import owners.* from "./owners"
  import route.* from "./route"
  import search.* from "./search"
  // Without the export, the proofs at the end could not set the sizes.
  import tree_start.*
  export tree_start.*

  // ===== 2. THE CORE PROMISES: the labels are in README.md =====

  // Core promise b1:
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

  // Whether the caller surely reaches a group that ends its search: this group serves the
  // leaf shard with the key, or tells the caller to wait for a shard on its way.
  def callerGetsAnswer(key: Key, search: Search): bool = groups.keys().exists(id => {
    val members = groups.get(id).members
    val notAsked = members.exclude(search.nextEntry.processes)
    and {
      // The leader is not among them, or they alone would be a majority.
      2 * notAsked.size() <= members.size(),
      or {
        shardsWithKey(shardsServedBy(groups, id), key).exists(shard => shard.level == 0),
        shardsWithKey(shardsArrivingAt(groups, id), key) != Set(),
      },
    }
  })

  // Core promise a1:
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
    // A search has no next step once the caller has its answer. If it has no next step
    // without an answer, then the caller has given up. Such a search stays as it is here,
    // so it is never over.
    def searchesAfterStep(search) = {
      val nextSearches =
        possibleNextSearches(rootEntry, groups, ALL_PROCESSES, key, search)
      if (nextSearches == Set() and not(callerGetsAnswer(key, search))) Set(search)
      else nextSearches
    }
    // Takes all possible steps of all searches together, this many times. So an empty set
    // at the end means that all searches are over.
    val searchesAtTheEnd = 1.to(mostSteps).fold(firstSearches, (searches, _) =>
      searches.map(search => searchesAfterStep(search)).flatten())
    searchesAtTheEnd == Set()
  })

  val allPromisesHold = and { everyShardHasOneGroup, everyCallerCanFindItsKey }

  // --- What happens at some time ---

  // These promises are about a whole run, and not about one state. They are only for a
  // tree with one key, so with one shard on each level.

  // Both take this as true: on each level, a step of a move that is possible again and
  // again happens at some time.
  temporal possibleMoveStepsHappen = 0.to(ROOT_LEVEL).forall(level =>
    strongFair(moveGoesOn(level), (groups, rootEntry)))

  // Core promise a4:
  // Every move of a shard ends, and then all entries that lead to the shard are right.
  temporal everyMoveEnds = possibleMoveStepsHappen implies
    0.to(ROOT_LEVEL).forall(level => always(eventually(and {
      allReleasedShards.forall(shard => shard.level != level),
      allServedShards.forall(shard =>
        shard.level == level implies entriesPointTo(shard, groupServing(shard))),
    })))

  // Core promise a6, for a group:
  // Once a group starts no new moves and agrees to none, a process can join or leave it
  // at some time. This is more than everyMoveEnds says, because the group needs all of
  // its entries to be right at the same moment.
  temporal everyGroupGetsToChangeMembers = possibleMoveStepsHappen implies
    FIRST_MEMBERS.keys().forall(id =>
      eventually(always(givesAndAwaitsNoShard(id))) implies
        always(eventually(canChangeMembers(id))))

  // ===== 3. THE STEPS THAT THE CHECKER TRIES =====

  action start = treeStarts

  // Any step of route.qnt.
  action step = any {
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
    any {
      newGroupReceivesShard(shard),
      oldGroupDeletesCopy(shard),
      all { allServedShards.contains(shard), routeEntryIsUpdated(shard, key) },
    }
  }
}

// ===== 4. THE PROOFS: each one goes through every case for its sizes =====
//
// A caller changes nothing. So what is true for one caller is true for any number of
// them.

// Up to 4 leaf shards below the root, in 3 groups.
module tree_shards {
  import tree_promises(
    KEY_COUNT = 4, MIDDLE_LEVELS = 0,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE_PROCESSES = Set()
  ).*
}

// 2 or 3 levels, which can differ between the 2 keys, in 3 groups.
module tree_levels {
  import tree_promises(
    KEY_COUNT = 2, MIDDLE_LEVELS = 1,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE_PROCESSES = Set()
  ).*
}

// Up to 4 levels, and 2 shards on each level but the highest, in 2 groups.
module tree_deep {
  import tree_promises(
    KEY_COUNT = 2, MIDDLE_LEVELS = 2,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2)), FREE_PROCESSES = Set()
  ).*
}

// Up to 5 levels for one key, in 3 groups.
module tree_five_levels {
  import tree_promises(
    KEY_COUNT = 1, MIDDLE_LEVELS = 3,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE_PROCESSES = Set()
  ).*
}

// 4 processes join and leave 2 groups, any number of times.
module tree_processes {
  import tree_promises(
    KEY_COUNT = 2, MIDDLE_LEVELS = 0,
    FIRST_MEMBERS = Map(1 -> Set(1, 2), 2 -> Set(3)), FREE_PROCESSES = Set(4)
  ).*
}

// 5 processes join and leave 2 groups, for one key.
module tree_five {
  import tree_promises(
    KEY_COUNT = 1, MIDDLE_LEVELS = 0,
    FIRST_MEMBERS = Map(1 -> Set(1, 2, 3), 2 -> Set(4)), FREE_PROCESSES = Set(5)
  ).*
}

// 4 processes join and leave 2 groups, and the tree has 2 or 3 levels.
module tree_all {
  import tree_promises(
    KEY_COUNT = 1, MIDDLE_LEVELS = 1,
    FIRST_MEMBERS = Map(1 -> Set(1, 2), 2 -> Set(3)), FREE_PROCESSES = Set(4)
  ).*
}

// The same tree, to show that every move ends, and that every group gets to change its
// members.
module tree_ends {
  import tree_promises(
    KEY_COUNT = 1, MIDDLE_LEVELS = 1,
    FIRST_MEMBERS = Map(1 -> Set(1, 2), 2 -> Set(3)), FREE_PROCESSES = Set(4)
  ).*
}

// 4 processes join and leave 3 groups, and the tree has 2 or 3 levels.
module tree_groups {
  import tree_promises(
    KEY_COUNT = 1, MIDDLE_LEVELS = 1,
    FIRST_MEMBERS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE_PROCESSES = Set(4)
  ).*
}
