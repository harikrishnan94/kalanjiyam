// How a caller finds the process group that has a key. A caller is a client or a process.
//
// The shards form a B+ tree. The leaf shards have the normal records. Each shard above
// them has entries. An entry says for a key which processes have the next shard on the
// way down. All entries together are the ROUTE table. The highest shard is the root. Any
// group can have any of the shards, and an entry moves with the shard that it is in.
//
// There can be any number of levels. It can differ from key to key, and change at any
// time. More levels only mean that a caller is sent on more often.
//
// An entry is for a range of keys. This range can have more than one shard, if they are
// all in the same group. An entry also names the leader, as far as it is known. That
// only saves time, so it is not in the model.
module route {
  import pezhai.* from "./pezhai"
  import raft.* from "./raft"

  // The leaf shards are on level 0. A higher number only means nearer to the root. An
  // implementation can use something else. But an entry must show which level it is for,
  // because two shards on the way to a key can have the same range. A number for each
  // shard is not enough: an entry stays as it is when its shard splits or merges.
  type Shard = { level: int, range: Range }
  pure def leaf(r: Range): Shard = { level: 0, range: r }
  pure def withKey(some: Set[Shard], key: Key): Set[Shard] =
    some.filter(s => s.range.covers(key))

  // The next shard on the way to a key: its level, which also says if it is a leaf, and
  // the processes of the group that has it.
  type Entry = { level: int, processes: Set[Process] }
  type Entries = Key -> Entry

  // Each group has a number that no other group ever gets. Callers do not need it to
  // find a key, so it is not in the entries.
  type GroupId = int
  type Group = {
    // The shards that it has, and the entries in each. A leaf shard has none.
    shards: Shard -> Entries,
    // The shards that it has given up, and the group that gets each of them. It keeps
    // such a shard until all entries name the processes of the new group.
    leaving: Shard -> { group: GroupId, processes: Set[Process] },
    copies: Copies,
  }
  type Groups = GroupId -> Group

  pure def servedBy(groups: Groups, group: GroupId): Set[Shard] =
    groups.get(group).shards.keys().exclude(groups.get(group).leaving.keys())
  // The shards that another group has given up for this one, and that it does not have
  // yet. The other group tells it. That it has agreed to take them is not enough.
  pure def arrivingAt(groups: Groups, group: GroupId): Set[Shard] =
    groups.keys().map(g => groups.get(g).leaving.keys().filter(s =>
      groups.get(g).leaving.get(s).group == group)).flatten()
      .exclude(groups.get(group).shards.keys())

  // A caller sends its request to the processes of an entry. The request has the key and
  // the level of the entry. It asks for a shard with this key, on this level or below.
  // The level can be gone by now. With "or below", a group can still answer if it has a
  // lower shard with the key. If not, the caller starts from the root again.
  type Search = {
    entry: Entry,
    // Whether the caller has followed an entry from a wrong group since it last started.
    fromWrongGroup: bool,
  }
  pure def fromRoot(root: Entry): Search = { entry: root, fromWrongGroup: false }
  // A cached entry can be out of date in any way. So this has every process with every
  // level.
  pure def cached(
    root: Entry, processes: Set[Process], fromWrongGroup: bool
  ): Set[Search] =
    tuples(0.to(root.level), processes).map(((level, process)) => {
      entry: { level: level, processes: Set(process) }, fromWrongGroup: fromWrongGroup
    })

  // The shards that such a request asks for, if the group knows them. It knows those that
  // it has, also after it has given them up, and those that are on their way to it.
  pure def knownBy(
    groups: Groups, group: GroupId, key: Key, level: int
  ): Set[Shard] =
    groups.get(group).shards.keys().union(groups.arrivingAt(group)).withKey(key)
      .filter(s => s.level <= level)
  // The groups that know such a shard, and whose leader the caller reaches. A process
  // answers for the group that it is in now. When the entry was made, it can have been in
  // another one. Without the level in the request, such a process could send the caller
  // around in circles.
  pure def reachedBy(groups: Groups, key: Key, entry: Entry): Set[GroupId] =
    groups.keys().filter(g => groups.knownBy(g, key, entry.level) != Set() and
      groups.get(g).copies.leadTo(entry.processes))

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
  // entry as wrong. Here they all answer. If one is down, the caller may have to start
  // from the root again, until the others know the leader.
  pure def afterAsking(
    root: Entry, groups: Groups, processes: Set[Process], key: Key, search: Search
  ): Set[Search] = {
    val reached = groups.reachedBy(key, search.entry)
    if (reached == Set())
      Set(fromRoot(root)).union(
        if (search.fromWrongGroup) Set() else root.cached(processes, true))
    else reached.map(g => {
      val group = groups.get(g)
      groups.knownBy(g, key, search.entry.level).map(s =>
        if (group.leaving.keys().contains(s)) Set({ ...search,
          entry: { level: s.level, processes: group.leaving.get(s).processes } })
        else if (groups.arrivingAt(g).contains(s) or s.level == 0) Set()
        else Set({ ...search, entry: group.shards.get(s).get(key) })
      ).flatten()
    }).flatten()
  }
}
