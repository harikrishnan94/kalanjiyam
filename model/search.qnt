// SEARCH: how a caller finds the group that has a key.
//
// Real model. It searches in the tree of route.qnt. tree_promises.qnt proves that a
// caller always finds its key, or learns that it must wait. tree_refinement.qnt proves
// that this answer is right. There is no state here, because a caller changes nothing.
//
// THE STORY
//
// A caller is a client, or a process that needs a key of another group. It goes down the
// tree, one ROUTE entry after the other, until it asks a group that serves the leaf shard
// with its key:
//
//   1. The list outside of the cluster:  the root is with {1, 2, 3}.
//   2. It asks {1, 2, 3} for key 1:      "The next shard is on level 0, with {4, 5, 6}."
//   3. It asks {4, 5, 6} for key 1:      "I serve it."
//
// To save steps, a caller can also start with an entry from its cache. Such an entry can
// be out of date in any way. So a group that the caller asks can be the wrong one.
//
// Each request has the key and the level of the entry. It asks for a shard with this key
// on this level or below. The level can be gone by now. With "or below", a group can
// still answer if it has a lower shard with the key. If not, the caller starts from the
// root again.
//
// If shards, levels, or members change while the caller searches, it may have to start
// again. So it finds the group once they stay as they are for long enough.
//
// TAKEN AS TRUE, because raft_promises.qnt proves it: a caller reaches the leader of a
// group if it asks enough of its members. The others must be too few for a majority. If
// the caller asks fewer, it can reach the leader or miss it. All that it asks must
// answer. If one of them is down, the caller may have to start from the root again, until
// the others know the leader.
module search {
  import pezhai.* from "./pezhai"
  import owners.* from "./owners"
  import route.* from "./route"

  // ===== 1. WHAT THE DATA LOOKS LIKE =====

  // Where a caller is in its search.
  type Search = {
    // The caller asks the processes of this entry next.
    nextEntry: RouteEntry,
    // A wrong group can give the caller a hint: an entry from the cache of that group.
    // This is true if the caller has followed such a hint since it last started.
    usedHintFromWrongGroup: bool,
  }

  // ===== 2. HOW A SEARCH STARTS =====

  pure def searchFromRoot(topEntry: RouteEntry): Search =
    { nextEntry: topEntry, usedHintFromWrongGroup: false }

  // Every search that can start with an entry from a cache. Nobody knows what is in a
  // cache. So this has each process with each level. An entry with more processes needs
  // no case of its own: it leads only to searches to which one of its processes alone
  // also leads. topEntry says how high the tree is.
  pure def searchesFromCache(
    topEntry: RouteEntry, allProcesses: Set[Process], isHintFromWrongGroup: bool
  ): Set[Search] =
    tuples(0.to(topEntry.level), allProcesses).map(((level, process)) => {
      nextEntry: { level: level, processes: Set(process) },
      usedHintFromWrongGroup: isHintFromWrongGroup,
    })

  // ===== 3. WHAT A GROUP ANSWERS =====

  // The shards with this key, on this level or below, that the group can answer for. It
  // knows the shards that it has, also those that it has released, and those that are on
  // their way to it.
  pure def shardsKnownBy(
    allGroups: Groups, id: GroupId, key: Key, level: int
  ): Set[Shard] = {
    val ownShards = allGroups.get(id).shards.keys()
    val knownShards = ownShards.union(shardsArrivingAt(allGroups, id))
    shardsWithKey(knownShards, key).filter(shard => shard.level <= level)
  }

  // The next search after this group has answered for this shard. The result is empty if
  // the search is over: the group serves the leaf shard, or tells the caller to wait.
  pure def searchesAfterAnswer(
    allGroups: Groups, id: GroupId, shard: Shard, key: Key, search: Search
  ): Set[Search] = {
    val group = allGroups.get(id)
    val isReleased = group.releasedShards.keys().contains(shard)
    val isOnItsWay = shardsArrivingAt(allGroups, id).contains(shard)
    val isLeaf = shard.level == 0
    // The group has released the shard. It answers with a new entry for the same shard:
    // its level, and the members of the new group. This is not a hint from a cache, so
    // usedHintFromWrongGroup stays as it is.
    if (isReleased) Set({ ...search, nextEntry: {
      level: shard.level, processes: group.releasedShards.get(shard).newGroupMembers
    } })
    // The shard has not arrived yet, so the caller must wait. Or the group serves the
    // leaf shard, so the caller has found its key.
    else if (isOnItsWay or isLeaf) Set()
    // The group serves a higher shard. It answers with the entry for the next one.
    else Set({ ...search, nextEntry: group.shards.get(shard).get(key) })
  }

  // ===== 4. ONE STEP OF A SEARCH =====

  // All that the caller can do after it has asked the processes of its entry. This is
  // empty once the search is over.
  //
  // - A group that knows such a shard answers as above. If it knows more than one, it
  //   answers for one of them. Each of them is right, but the lowest one saves requests.
  // - A group that knows no such shard is wrong. It refuses, or it gives a hint from its
  //   cache, and says so. The caller follows only one such hint. If this leads to a wrong
  //   group again, or if the group refuses, the caller starts from the root.
  //
  // A process that has joined another group can refuse, while the next process of the
  // entry still leads to the right group. So the caller asks all processes of the entry
  // before it counts the entry as wrong.
  pure def possibleNextSearches(
    topEntry: RouteEntry, allGroups: Groups, allProcesses: Set[Process], key: Key,
    search: Search
  ): Set[Search] = {
    val askedProcesses = search.nextEntry.processes
    val level = search.nextEntry.level
    // The groups that know such a shard, and whose leader the caller can reach.
    val groupsThatCanAnswer = allGroups.keys().filter(id => and {
      allGroups.get(id).members.intersect(askedProcesses) != Set(),
      shardsKnownBy(allGroups, id, key, level) != Set(),
    })
    // Whether the caller surely reaches the leader of one of them: the members that it
    // did not ask are too few for a majority.
    val oneSurelyAnswers = groupsThatCanAnswer.exists(id => {
      val members = allGroups.get(id).members
      2 * members.exclude(askedProcesses).size() <= members.size()
    })
    val afterAnswer = groupsThatCanAnswer.map(id =>
      shardsKnownBy(allGroups, id, key, level).map(shard =>
        searchesAfterAnswer(allGroups, id, shard, key, search)).flatten()).flatten()
    // A hint can be anything, like an entry from a cache. "true" marks it as a hint.
    val afterHint = if (search.usedHintFromWrongGroup) Set()
      else searchesFromCache(topEntry, allProcesses, true)
    val afterWrongGroup = Set(searchFromRoot(topEntry)).union(afterHint)
    if (oneSurelyAnswers) afterAnswer else afterAnswer.union(afterWrongGroup)
  }
}
