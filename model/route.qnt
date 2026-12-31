// Real model: finding a key. It acts like owners.qnt. tree_promises.qnt has the proof.
//
// How a caller finds the process group that has a key. A caller is a client or a process.
// Meanwhile, shards move, split, and merge, the tree gets more or fewer levels, and
// processes join and leave.
//
// The shards form a B+ tree. The leaf shards have the normal records. Each shard above
// them has entries. An entry says for a key which processes have the next shard on the
// way down. All entries together are the ROUTE table. The highest shard is the root. Any
// group can have any of the shards, and an entry moves with the shard that it is in.
//
// This layer acts like the table in owners.qnt: a caller finds the group that the table
// names, or learns that it must wait. If shards, levels, or processes change while it
// searches, it may have to start again. So it finds the group once they stay as they are
// for long enough. promises.qnt proves that the data stays right for every order of
// the steps of that table. So there are no transactions and no content here.
//
// A group is only a set of processes here. Other files prove what this needs:
//
// - A caller reaches the leader of a group if it asks enough of its processes: the others
//   are too few for a majority. If it asks fewer, it can reach the leader or miss it. All
//   that it asks must answer. If one is down, the caller may have to start from the root
//   again, until the others know the leader. The proof is in raft_promises.qnt.
// - A group can change its shards and its entries in one step, or its processes. The
//   leader checks such a change also against the changes before it that still wait. The
//   proof is in transaction_promises.qnt, and for the processes in raft_promises.qnt.
//
// A step can depend on facts about another group. moves.qnt has these steps for one
// shard. messages_promises.qnt proves that groups can take them with messages alone, also
// if some get lost or come late. joining_promises.qnt proves the same for a process that
// joins.
//
// Also taken as true: a service outside of the cluster has a list of the processes with
// the root shard. Every caller that starts from the root gets this list as it is then.
//
// A group must wait before it can change its processes. Meanwhile it must start no new
// move and agree to none. Without this rule, it can wait forever. The proof is in two
// parts: movesEnd shows that the present moves end, and groupSettles shows the rest.
module route {
  import pezhai.* from "./pezhai"
  import owners.* from "./owners"

  // The leaf shards are on level 0. A higher number only means nearer to the root. The
  // number of levels can differ from key to key, and change at any time.
  type Shard = { level: int, range: Range }
  // The next shard on the way to a key, and the processes of the group that has it. The
  // level must be there, because two shards on the way can have the same range. A number
  // for each shard is not enough: an entry stays as it is when its shard splits or
  // merges.
  type Entry = { level: int, processes: Set[Process] }
  type Entries = Key -> Entry
  type Group = {
    processes: Set[Process],
    // The shards that it has, and the entries in each. A leaf shard has none.
    shards: Shard -> Entries,
    // The shards that it has given up, and the group that gets each of them. It keeps
    // such a shard until all entries name the processes of the new group.
    // The new group gets the entries as they were when the shard was given up.
    leaving: Shard -> { group: int, processes: Set[Process], entries: Entries },
  }
  type Groups = int -> Group

  pure def withKey(some: Set[Shard], key: Key): Set[Shard] =
    some.filter(s => s.range.covers(key))
  pure def servedBy(current: Groups, g: int): Set[Shard] =
    current.get(g).shards.keys().exclude(current.get(g).leaving.keys())
  // The shards that another group has given up for this one, and that it has not yet.
  pure def arrivingAt(current: Groups, g: int): Set[Shard] =
    current.keys().map(old => current.get(old).leaving.keys().filter(s =>
      current.get(old).leaving.get(s).group == g)).flatten()
      .exclude(current.get(g).shards.keys())

  // A caller sends its request to the processes of an entry. The request has the key and
  // the level of the entry. It asks for a shard with this key, on this level or below.
  // The level can be gone by now. With "or below", a group can still answer if it has a
  // lower shard with the key. If not, the caller starts from the root again.
  type Search = {
    entry: Entry,
    // Whether the caller has followed an entry from a wrong group since it last started.
    fromWrongGroup: bool,
  }
  pure def fromRoot(top: Entry): Search = { entry: top, fromWrongGroup: false }
  // A cached entry can be out of date in any way. So this has every process with every
  // level.
  pure def cached(top: Entry, some: Set[Process], fromWrongGroup: bool): Set[Search] =
    tuples(0.to(top.level), some).map(((level, process)) => {
      entry: { level: level, processes: Set(process) }, fromWrongGroup: fromWrongGroup
    })
  // The shards that such a request asks for, if the group knows them. It knows those that
  // it has, also after it has given them up, and those that are on their way to it.
  pure def knownBy(current: Groups, g: int, key: Key, level: int): Set[Shard] =
    current.get(g).shards.keys().union(current.arrivingAt(g)).withKey(key)
      .filter(s => s.level <= level)
  // What the caller can do after it has asked for its key. This is empty once it has
  // found the group that serves the key, or one that tells it to wait.
  //
  // - If the group knows more than one such shard, it answers for one of them. Each of
  //   them is right, but the lowest one saves requests. If the group serves this shard,
  //   and the shard is not a leaf, the group answers with the entry for the next one.
  // - If the group has given up this shard, it answers with a new entry for the same
  //   shard: its level, and the processes of the new group. This entry is not from a
  //   cache. So the caller can still follow one that is.
  // - If this shard is still on its way to the group, the caller must wait.
  // - A group that knows no such shard is wrong. It refuses, or answers with an entry
  //   from its cache, and says so. The caller follows only one such entry. If this leads
  //   to a wrong group again, or if the group refuses, the caller starts from the root.
  //
  // A process that has joined another group can refuse, while the next one still leads to
  // the right group. So the caller asks all processes of the entry before it counts the
  // entry as wrong.
  pure def afterAsking(
    top: Entry, current: Groups, every: Set[Process], key: Key, search: Search
  ): Set[Search] = {
    val asked = search.entry.processes
    // The groups that know such a shard, and whose leader the caller can reach.
    val maybe = current.keys().filter(g => and {
      current.get(g).processes.intersect(asked) != Set(),
      current.knownBy(g, key, search.entry.level) != Set(),
    })
    val surely = maybe.exists(g => 2 * current.get(g).processes.exclude(asked).size() <=
      current.get(g).processes.size())
    val answers = maybe.map(g => {
      val group = current.get(g)
      current.knownBy(g, key, search.entry.level).map(s =>
        if (group.leaving.keys().contains(s)) Set({ ...search,
          entry: { level: s.level, processes: group.leaving.get(s).processes } })
        else if (current.arrivingAt(g).contains(s) or s.level == 0) Set()
        else Set({ ...search, entry: group.shards.get(s).get(key) })
      ).flatten()
    }).flatten()
    if (surely) answers
    else answers.union(Set(fromRoot(top))).union(
      if (search.fromWrongGroup) Set() else top.cached(every, true))
  }

  var groups: Groups
  // The list that the service outside of the cluster has.
  var root: Entry

  def shards: Set[Shard] = groups.keys().map(g => groups.servedBy(g)).flatten()
  def groupOf(shard: Shard): int = groups.keys().fold(0, (found, g) =>
    if (groups.servedBy(g).contains(shard)) g else found)
  def oldGroups(shard: Shard): Set[int] =
    groups.keys().filter(g => groups.get(g).leaving.keys().contains(shard))
  // The shards that no other group has taken over.
  def shardsOf(g: int): Set[Shard] = groups.get(g).shards.keys()
    .filter(s => groups.servedBy(g).contains(s) or not(shards.contains(s)))
  def isRoot(shard: Shard): bool = shard.level == root.level
  def rightEntry(shard: Shard, g: int): Entry =
    { level: shard.level, processes: groups.get(g).processes }
  def isRouted(shard: Shard, g: int): bool =
    if (isRoot(shard)) root == rightEntry(shard, g)
    else shard.range.keysIn().forall(k => groups.keys().exists(above =>
      shardsOf(above).withKey(k).exists(s => s.level > shard.level and
        groups.get(above).shards.get(s).get(k) == rightEntry(shard, g))))
  def entriesIn(shard: Shard): Entries = groups.get(groupOf(shard)).shards.get(shard)

  action change(g: int, new: Group): bool =
    all { groups' = groups.set(g, new), root' = root }

  // A shard moves to another group in these steps:
  //
  // 1. giveUpShard: The new group agrees to take the shard. Then the old one stops to
  //    serve it.
  // 2. takeOverShard: The new group copies the content, and starts to serve the shard.
  // 3. updateRoute: Each entry of the shard gets the processes of the new group.
  // 4. forget: The old group no longer keeps the shard.
  //
  // Between 1 and 2, callers must wait.
  action giveUpShard(shard: Shard, new: int): bool = {
    val old = groups.get(groupOf(shard))
    all {
      groupOf(shard) != new,
      changeShards(groupOf(shard), Set(shard), { ...old, leaving: old.leaving.put(shard,
        { group: new, processes: groups.get(new).processes, entries: entriesIn(shard) })
      }),
    }
  }
  action takeOverShard(shard: Shard): bool = {
    nondet old = oldGroups(shard).oneOf()
    val new = groups.get(old).leaving.get(shard).group
    all {
      groups.arrivingAt(new).contains(shard),
      groups' = groups.setBy(new, g => { ...g,
        shards: g.shards.put(shard, groups.get(old).leaving.get(shard).entries) })
        // Nothing uses these entries from now on. The checker has fewer states then.
        .setBy(old, g => { ...g, shards: g.shards.set(shard, Map()),
          leaving: g.leaving.setBy(shard, move => { ...move, entries: Map() }) }),
      root' = root,
    }
  }
  def canForget(shard: Shard, old: int): bool =
    isRouted(shard, groups.get(old).leaving.get(shard).group)
  action forget(shard: Shard): bool = {
    nondet old = oldGroups(shard).oneOf()
    val group = groups.get(old)
    all {
      canForget(shard, old),
      change(old, { ...group,
        shards: group.shards.without(shard), leaving: group.leaving.without(shard) }),
    }
  }
  // An entry gets the present processes of the group that now serves the shard. That
  // group asks for this, and the group that serves the shard above does it. For the root,
  // the service outside of the cluster does it. Only an entry for this level can change.
  // So while the shard directly above is on its way, this waits.
  action updateRoute(shard: Shard, key: Key): bool = {
    val right = rightEntry(shard, groupOf(shard))
    if (isRoot(shard)) all { root != right, root' = right, groups' = groups }
    else {
      nondet above = shards.withKey(key).filter(s => s.level > shard.level and
        entriesIn(s).get(key).level == shard.level and
        entriesIn(s).get(key) != right).oneOf()
      val group = groups.get(groupOf(above))
      change(groupOf(above), { ...group,
        shards: group.shards.set(above, entriesIn(above).set(key, right)) })
    }
  }
  // A shard splits, or merges with the next one, only inside of its group. So all entries
  // stay right, because they name the processes and not the shard. The root never moves,
  // splits, or merges.
  action splitShard(shard: Shard, key: Key): bool = {
    val group = groups.get(groupOf(shard))
    val entries = entriesIn(shard)
    all {
      shard.range.begin < key and key < shard.range.end,
      changeShards(groupOf(shard), Set(shard), { ...group,
        shards: group.shards.without(shard)
          .put({ ...shard, range: { begin: shard.range.begin, end: key } },
            entries.keys().filter(k => k < key).mapBy(k => entries.get(k)))
          .put({ ...shard, range: { begin: key, end: shard.range.end } },
            entries.keys().filter(k => k >= key).mapBy(k => entries.get(k)))
      }),
    }
  }
  action mergeShards(first: Shard, second: Shard): bool = {
    val group = groups.get(groupOf(first))
    val more = entriesIn(second)
    all {
      first.level == second.level and first.range.end == second.range.begin,
      groupOf(first) == groupOf(second),
      changeShards(groupOf(first), Set(first, second), { ...group,
        shards: group.shards.without(first).without(second).put(
          { ...first, range: { begin: first.range.begin, end: second.range.end } },
          more.keys().fold(entriesIn(first), (some, k) => some.put(k, more.get(k))))
      }),
    }
  }
  // Only for giveUpShard, splitShard, and mergeShards. The last move of these shards must
  // be over. Without this, callers could miss a shard.
  def canChange(shard: Shard): bool = shards.contains(shard) and oldGroups(shard) == Set()
  action changeShards(g: int, changed: Set[Shard], new: Group): bool = all {
    changed.forall(s => canChange(s) and not(isRoot(s))),
    change(g, new),
  }

  // The tree gets one more level for the keys of this shard, or one less. The group with
  // the next shard above does this alone: it moves the entries for these keys from one of
  // its shards to the other.
  action addLevel(shard: Shard): bool = {
    val covered = shard.range.keysIn()
    // The shards of a group whose entry for the key goes past the new level.
    def above(g, key) = groups.servedBy(g).withKey(key).filter(s => s.level > shard.level
      and groups.get(g).shards.get(s).get(key).level < shard.level)
    nondet id = groups.keys().filter(g => covered.forall(k => above(g, k) != Set()))
      .oneOf()
    val group = groups.get(id)
    val here = rightEntry(shard, id)
    change(id, { ...group,
      shards: group.shards.keys().mapBy(s => {
        val entries = group.shards.get(s)
        entries.keys().mapBy(k => if (covered.contains(k) and above(id, k).contains(s))
          here else entries.get(k))
      }).put(shard, covered.mapBy(k =>
        above(id, k).fold(here, (_, s) => group.shards.get(s).get(k))))
    })
  }
  action removeLevel(shard: Shard): bool = {
    val group = groups.get(groupOf(shard))
    val here = rightEntry(shard, groupOf(shard))
    def isAbove(s, key) = shard.range.covers(key) and
      group.shards.get(s).keys().contains(key) and group.shards.get(s).get(key) == here
    all {
      shard.level > 0,
      oldGroups(shard) == Set(),
      shard.range.keysIn().forall(k =>
        groups.servedBy(groupOf(shard)).exists(s => isAbove(s, k))),
      change(groupOf(shard), { ...group,
        shards: group.shards.without(shard).keys().mapBy(s =>
          group.shards.get(s).keys().mapBy(k =>
            if (isAbove(s, k)) entriesIn(shard).get(k) else group.shards.get(s).get(k)))
      }),
    }
  }

  // A process joins a group, or leaves it. The group first waits until all entries name
  // its present processes, also the list for the root. It also waits for the end of every
  // move that it takes part in, because the other group knows its present processes too.
  // Without this, callers could get only processes that have left.
  def isSettled(g: int): bool = {
    isQuiet(g) and
      groups.servedBy(g).forall(s => isRouted(s, g) and oldGroups(s) == Set())
  }
  // It takes part in no move.
  def isQuiet(g: int): bool =
    groups.get(g).leaving == Map() and groups.arrivingAt(g) == Set()
  action changeProcesses(g: int, process: Process): bool = {
    val group = groups.get(g)
    val isIn = group.processes.contains(process)
    all {
      if (isIn) group.processes != Set(process)
      else groups.keys().forall(other =>
        not(groups.get(other).processes.contains(process))),
      isSettled(g),
      change(g, { ...group, processes: if (isIn) group.processes.exclude(Set(process))
        else group.processes.union(Set(process)) }),
    }
  }
}
