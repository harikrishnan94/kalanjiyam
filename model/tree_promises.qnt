// What the model proves about the tree of shards: a caller finds every key. Meanwhile,
// shards move, split, and merge, the tree gets more or fewer levels, processes join and
// leave, and groups change their leaders, all at any time. kalanjiyam.qnt says what this
// takes as true. The proofs are at the end, and say which of this they have together.
//
// promises.qnt already proves that a group acts like one process, and that no data gets
// lost. So there are no transactions here. Callers change nothing, so what holds for one
// caller holds for any number of them.
module tree_promises {
  import pezhai.* from "./pezhai"
  import raft.* from "./raft"
  import route.* from "./route"
  import kalanjiyam.* from "./kalanjiyam"

  // The keys are 1 up to this number. So there are also at most this many leaf shards.
  const KEYS: int
  // The levels that the tree can have between the root and the leaves.
  const MIDDLE: int
  // The processes of each group.
  const GROUPS: GroupId -> List[Process]
  // These can join a group.
  const FREE: Set[Process]
  // The checker needs an end to this. All groups together get at most this many new
  // leaders, after the first ones.
  const NEW_LEADERS: int

  pure val ALL: Range = { begin: 1, end: KEYS + 1 }
  pure val PROCESSES = GROUPS.keys().map(g =>
    GROUPS.get(g).indices().map(i => GROUPS.get(g)[i])).flatten().union(FREE)

  // On each level, at most one shard has a key, and one group serves it. If no group
  // serves it, the shard is on its way from one group to another. Every key has a leaf.
  // No process is in two groups.
  val oneOwner = and {
    tuples(ALL.keysIn(), 0.to(root.level)).forall(((key, level)) => {
      val now = tuples(groups.keys(), shards.withKey(key)).filter(((g, s)) =>
        s.level == level and groups.servedBy(g).contains(s))
      val before = groups.keys().filter(g =>
        groups.get(g).leaving.keys().withKey(key).exists(s => s.level == level))
      and {
        now.size() <= 1 and before.size() <= 1,
        level == 0 implies now != Set() or before != Set(),
      }
    }),
    tuples(groups.keys(), groups.keys()).forall(((a, b)) =>
      a == b or copiesOf(a).keys().intersect(copiesOf(b).keys()) == Set()),
  }

  // A caller finds the group that serves its key, or one that tells it to wait, whatever
  // is in its own cache and in all others. It follows at most two entries that lead
  // only to wrong groups. Then it goes from the root to the leaf, and follows at most two
  // entries for each shard below the root. If the groups change during this, it may have
  // to start from the root again.
  val keyIsFound = ALL.keysIn().forall(key => {
    val first = Set(fromRoot(root)).union(root.cached(PROCESSES, false))
    val levels = groups.keys().map(g => shardsOf(g).withKey(key)).flatten().size()
    1.to(2 + 1 + 2 * (levels - 1)).fold(first, (searches, _) =>
      searches.map(s => root.afterAsking(groups, PROCESSES, key, s)).flatten()
    ) == Set()
  })

  // A group tells a caller to wait for a shard only while no group serves it.
  val waitIsNeeded = groups.keys().forall(g =>
    groups.arrivingAt(g).intersect(shards) == Set())

  val safe = and { oneOwner, keyIsFound, waitIsNeeded }

  // Every move of a shard ends, and all its entries become right. So no group waits
  // forever for another one. This needs a step to happen at some time if it is possible
  // again and again. It is only for a tree with one key, so with one shard on each level.
  temporal movesEnd = and {
    weakFair(copyWrites, (groups, root)),
    0.to(MIDDLE + 1).forall(level => strongFair(finish(level), (groups, root))),
  } implies 0.to(MIDDLE + 1).forall(level => always(eventually(and {
    groups.keys().forall(g => groups.get(g).leaving.keys().forall(s => s.level != level)),
    shards.forall(s => s.level == level implies isRouted(s, groupOf(s))),
  })))

  // The first group has all shards. Every other tree comes from this one, because the
  // shards split and move.
  action start = initWith(GROUPS.keys().mapBy(g => {
    processes: GROUPS.get(g),
    shards: if (g == 1) Set({ level: MIDDLE + 1, range: ALL }, leaf(ALL)) else Set()
  }), Map())

  action step = any {
    copyWrites,
    startMove,
    rearrange,
    changeLevels,
    changeProcesses,
    all { newLeaders < NEW_LEADERS, startLeader },
  }
  action startMove = {
    nondet shard = shards.oneOf()
    nondet group = groups.keys().oneOf()
    giveUp(shard, group)
  }
  // Any step that ends a change of a shard on this level.
  action finish(level: int): bool = {
    nondet shard = groups.keys().map(g => groups.get(g).shards.keys()).flatten()
      .filter(s => s.level == level).oneOf()
    nondet key = shard.range.keysIn().oneOf()
    any {
      takeOver(shard),
      forget(shard),
      all { shards.contains(shard), updateRoute(shard, key) },
    }
  }
  action changeLevels = {
    nondet begin = ALL.keysIn().oneOf()
    nondet end = ALL.keysIn().map(k => k + 1).oneOf()
    nondet level = 1.to(MIDDLE).oneOf()
    nondet shard = shards.oneOf()
    any {
      all { begin < end, addLevel({ level: level, range: { begin: begin, end: end } }) },
      removeLevel(shard),
    }
  }
  action changeProcesses = {
    nondet group = groups.keys().oneOf()
    nondet process = PROCESSES.oneOf()
    any { join(group, process), leave(group, process) }
  }
}

// The proofs. Each one goes through every case for its numbers. Nothing checks larger
// numbers.
//
// A caller looks for one key at a time. So the shards of other keys only matter when
// shards split and merge.

// Up to 4 leaf shards below the root, in 3 groups.
module tree_shards {
  import tree_promises(
    KEYS = 4, MIDDLE = 0, GROUPS = Map(1 -> [1], 2 -> [2], 3 -> [3]), FREE = Set(),
    NEW_LEADERS = 0
  ).*
}

// 2 or 3 levels, which can differ between the 2 keys. Shards on the middle level also
// move, split, and merge.
module tree_levels {
  import tree_promises(
    KEYS = 2, MIDDLE = 1, GROUPS = Map(1 -> [1], 2 -> [2], 3 -> [3]), FREE = Set(),
    NEW_LEADERS = 0
  ).*
}

// 2 to 5 levels.
module tree_deep {
  import tree_promises(
    KEYS = 1, MIDDLE = 3, GROUPS = Map(1 -> [1], 2 -> [2], 3 -> [3]), FREE = Set(),
    NEW_LEADERS = 0
  ).*
}

// 4 processes join and leave 2 groups, any number of times. Both groups can change their
// leader.
module tree_processes {
  import tree_promises(
    KEYS = 2, MIDDLE = 0, GROUPS = Map(1 -> [1, 2], 2 -> [3]), FREE = Set(4),
    NEW_LEADERS = 2
  ).*
}

// Everything together, but for one key: 4 processes in 3 groups, and 2 or 3 levels.
module tree_all {
  import tree_promises(
    KEYS = 1, MIDDLE = 1, GROUPS = Map(1 -> [1], 2 -> [2], 3 -> [3]), FREE = Set(4),
    NEW_LEADERS = 1
  ).*
}
