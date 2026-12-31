// Proof for route.qnt: it acts like owners.qnt, and a caller finds every key. The sizes
// are at the end.
module tree_promises {
  import pezhai.* from "./pezhai"
  import owners.* from "./owners"
  import route.* from "./route"
  import moves.* from "./moves"

  // The keys are 1 up to this number.
  const KEYS: int
  // The levels that the tree can have between the root and the leaves.
  const MIDDLE: int
  // The processes of each group at the start.
  const GROUPS: int -> Set[int]
  // These can join a group.
  const FREE: Set[int]
  // Whether the proof also compares each step with the table and with moves.qnt. This
  // makes more states, so only the smaller proofs do it.
  const COMPARE: bool

  pure val ALL: Range = { begin: 1, end: KEYS + 1 }
  pure val PROCESSES = GROUPS.keys().map(g => GROUPS.get(g)).flatten().union(FREE)

  // The table and the moves one step before, if COMPARE says so.
  var last: { table: Owners, moves: Shard -> Move[Set[Process]] }

  // The shards that a group has given up, and still keeps.
  def kept: Set[Shard] = groups.keys().map(g => groups.get(g).leaving.keys()).flatten()
  // The table that this layer acts like.
  def owned: Owners = {
    val pairs = tuples(groups.keys(), groups.keys().map(g => shardsOf(g)).flatten())
      .filter(((g, s)) => s.level == 0 and shardsOf(g).contains(s))
    pairs.fold(Map(), (sum, pair) => {
      val leaving = groups.get(pair._1).leaving
      sum.put(pair._2.range, { has: pair._1,
        gets: if (leaving.keys().contains(pair._2)) leaving.get(pair._2).group
          else pair._1 })
    })
  }

  // How one shard moves. The entries of the root shard are the list of the service.
  def moveOf(shard: Shard): Move[Set[Process]] = {
    val old = oldGroups(shard).fold(0, (_, g) => g)
    val isServed = shards.contains(shard)
    val has = if (isServed) groupOf(shard) else old
    {
      has: has,
      gets: if (isServed) has else groups.get(old).leaving.get(shard).group,
      keeps: if (isServed and old != 0) old else has,
      groups: groups.keys().mapBy(g => groups.get(g).processes),
      entries: shard.range.keysIn().mapBy(k => nextAbove(shard, k).processes),
    }
  }
  // The entry of this key for the shard: the lowest one above it.
  def nextAbove(shard: Shard, key: Key): Entry =
    groups.keys().fold({ level: root.level + 1, entry: root }, (lowest, g) =>
      shardsOf(g).withKey(key).fold(lowest, (found, s) =>
        if (shard.level < s.level and s.level < found.level)
          { level: s.level, entry: groups.get(g).shards.get(s).get(key) }
        else found)).entry
  def moves: Shard -> Move[Set[Process]] = shards.union(kept).mapBy(s => moveOf(s))

  val actsLikeTheTable = COMPARE implies last.table.isChange(owned)
  // Each shard moves as in moves.qnt, and a new one starts without a move. Also, this
  // layer allows a step exactly when that file does. So groups can take these steps with
  // messages alone. Only for updateRoute this layer is stricter: it waits while the shard
  // above is on its way.
  val actsLikeTheMoves = COMPARE implies and {
    moves.keys().forall(s =>
      if (last.moves.keys().contains(s)) last.moves.get(s).isMoveStep(moves.get(s))
      else moves.get(s).isOver()),
    moves.keys().forall(s => and {
      canChange(s) == moves.get(s).isOver(),
      groups.keys().exists(g => groups.arrivingAt(g).contains(s)) ==
        moves.get(s).canArrive(),
      oldGroups(s).forall(old => canForget(s, old) == moves.get(s).canLetGo()),
    }),
    groups.keys().forall(g => isSettled(g) ==
      moves.keys().forall(s => moves.get(s).canChangeGroup(g))),
  }
  // On each level, at most one shard has a key, and one group serves it or gives it up.
  val oneOwner = and {
    tuples(ALL.keysIn(), 0.to(root.level)).forall(((key, level)) => {
      val now = tuples(groups.keys(), shards.withKey(key)).filter(((g, s)) =>
        s.level == level and groups.servedBy(g).contains(s))
      val old = groups.keys().filter(g =>
        groups.get(g).leaving.keys().withKey(key).exists(s => s.level == level))
      and {
        now.size() <= 1 and old.size() <= 1,
        level == 0 implies now != Set() or old != Set(),
      }
    }),
    tuples(groups.keys(), groups.keys()).forall(((a, b)) => a == b or
      groups.get(a).processes.intersect(groups.get(b).processes) == Set()),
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
  val waitIsNeeded =
    groups.keys().forall(g => groups.arrivingAt(g).intersect(shards) == Set())
  val safe = and {
    actsLikeTheTable, actsLikeTheMoves, oneOwner, keyIsFound, waitIsNeeded
  }

  // Every move of a shard ends, and all its entries become right. This needs a step to
  // happen at some time if it is possible again and again. It is only for a tree with one
  // key, so with one shard on each level.
  temporal movesEnd = 0.to(MIDDLE + 1).forall(level =>
    strongFair(finish(level), (groups, root))
  ) implies 0.to(MIDDLE + 1).forall(level => always(eventually(and {
    groups.keys().forall(g => groups.get(g).leaving.keys().forall(s => s.level != level)),
    shards.forall(s => s.level == level implies isRouted(s, groupOf(s))),
  })))

  // Once a group starts no new moves and agrees to none, it can change its processes. It
  // needs that all its entries are right at the same moment.
  temporal groupSettles = 0.to(MIDDLE + 1).forall(level =>
    strongFair(finish(level), (groups, root))
  ) implies GROUPS.keys().forall(g =>
    eventually(always(isQuiet(g))) implies always(eventually(isSettled(g))))

  // The first group has all shards. Every other tree comes from this one, because the
  // shards split and move.
  action start = {
    pure val top = { level: MIDDLE + 1, range: ALL }
    all {
      groups' = GROUPS.keys().mapBy(g => {
        processes: GROUPS.get(g),
        shards: if (g != 1) Map() else Map(
          top -> ALL.keysIn().mapBy(_ => { level: 0, processes: GROUPS.get(1) }),
          { level: 0, range: ALL } -> Map()),
        leaving: Map(),
      }),
      root' = { level: MIDDLE + 1, processes: GROUPS.get(1) },
      last' = { table: Map(ALL -> { has: 1, gets: 1 }), moves: Map() },
    }
  }
  action step = all {
    last' = if (COMPARE) { table: owned, moves: moves } else last,
    any {
      {
        nondet shard = kept.oneOf()
        any { takeOverShard(shard), forget(shard) }
      },
      {
        nondet shard = shards.oneOf()
        any {
          {
            nondet g = groups.keys().oneOf()
            giveUpShard(shard, g)
          },
          {
            nondet key = shard.range.keysIn().oneOf()
            any { updateRoute(shard, key), splitShard(shard, key) }
          },
          {
            nondet second = shards.oneOf()
            mergeShards(shard, second)
          },
          removeLevel(shard),
        }
      },
      {
        nondet begin = ALL.keysIn().oneOf()
        nondet end = ALL.keysIn().map(k => k + 1).oneOf()
        nondet level = 1.to(MIDDLE).oneOf()
        all { begin < end, addLevel({ level: level, range: { begin: begin, end: end } }) }
      },
      {
        nondet g = groups.keys().oneOf()
        nondet process = PROCESSES.oneOf()
        changeProcesses(g, process)
      },
    },
  }
  // Any step that ends a change of a shard on this level.
  action finish(level: int): bool = {
    nondet shard = kept.union(shards).filter(s => s.level == level).oneOf()
    nondet key = shard.range.keysIn().oneOf()
    all {
      last' = if (COMPARE) { table: owned, moves: moves } else last,
      any {
        takeOverShard(shard),
        forget(shard),
        all { shards.contains(shard), updateRoute(shard, key) },
      },
    }
  }
}

// The proofs. Each one goes through every case for its numbers. A caller changes nothing,
// so what holds for one caller holds for any number of them.

// Up to 4 leaf shards below the root, in 3 groups.
module tree_shards {
  import tree_promises(
    KEYS = 4, MIDDLE = 0, COMPARE = false,
    GROUPS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE = Set()
  ).*
}

// 2 or 3 levels, which can differ between the 2 keys, in 3 groups.
module tree_levels {
  import tree_promises(
    KEYS = 2, MIDDLE = 1, COMPARE = false,
    GROUPS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE = Set()
  ).*
}

// Up to 4 levels, and 2 shards on each level but the highest, in 2 groups.
module tree_deep {
  import tree_promises(
    KEYS = 2, MIDDLE = 2, COMPARE = false,
    GROUPS = Map(1 -> Set(1), 2 -> Set(2)), FREE = Set()
  ).*
}

// Up to 5 levels for one key, in 3 groups.
module tree_five_levels {
  import tree_promises(
    KEYS = 1, MIDDLE = 3, COMPARE = false,
    GROUPS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE = Set()
  ).*
}

// 4 processes join and leave 2 groups, any number of times.
module tree_processes {
  import tree_promises(
    KEYS = 2, MIDDLE = 0, COMPARE = false,
    GROUPS = Map(1 -> Set(1, 2), 2 -> Set(3)), FREE = Set(4)
  ).*
}

// The same with 5 processes, for one key.
module tree_five {
  import tree_promises(
    KEYS = 1, MIDDLE = 0, COMPARE = true,
    GROUPS = Map(1 -> Set(1, 2, 3), 2 -> Set(4)), FREE = Set(5)
  ).*
}

// 4 processes join and leave 2 groups, and the tree has 2 or 3 levels.
module tree_all {
  import tree_promises(
    KEYS = 1, MIDDLE = 1, COMPARE = true,
    GROUPS = Map(1 -> Set(1, 2), 2 -> Set(3)), FREE = Set(4)
  ).*
}

// The same, to show that every move ends and that every group can change its processes.
module tree_ends {
  import tree_promises(
    KEYS = 1, MIDDLE = 1, COMPARE = false,
    GROUPS = Map(1 -> Set(1, 2), 2 -> Set(3)), FREE = Set(4)
  ).*
}

// 4 processes join and leave 3 groups, and the tree has 2 or 3 levels.
module tree_groups {
  import tree_promises(
    KEYS = 1, MIDDLE = 1, COMPARE = false,
    GROUPS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE = Set(4)
  ).*
}

// Also compares each step with the table: up to 3 leaf shards, in 3 groups.
module tree_table_shards {
  import tree_promises(
    KEYS = 3, MIDDLE = 0, COMPARE = true,
    GROUPS = Map(1 -> Set(1), 2 -> Set(2), 3 -> Set(3)), FREE = Set()
  ).*
}

// The same with 2 or 3 levels.
module tree_table_levels {
  import tree_promises(
    KEYS = 2, MIDDLE = 1, COMPARE = true,
    GROUPS = Map(1 -> Set(1), 2 -> Set(2)), FREE = Set()
  ).*
}
