// Kalanjiyam: transactions that read and change the keys of one shard. Each process has a
// Pezhai with a copy of every shard of its group.
//
// The model keeps these things apart:
//
// - Proved, for the numbers that each proof names: the promises in promises.qnt and
//   tree_promises.qnt. An implementation can rely on them if it follows the rules in this
//   file and in route.qnt.
// - Taken as true: what a storage engine and Raft do. pezhai.qnt and raft.qnt list it.
//   Known designs do this already, so nothing here proves it. Also, a service outside of
//   the cluster has a list of the processes with the root shard. Every caller that
//   starts from the root gets this list as it is then.
// - Only in the model: how transaction.qnt keeps track of transactions, that all groups
//   number their transactions together, that a group knows all its writes forever, and
//   that all groups are there from the start. An implementation need not match this. It
//   can start a group at any time. It can end one that has no shards and gets none, once
//   no client needs a status from it, and each group that took a shard from it knows
//   that it no longer keeps this shard.
// - Not in the model yet: a transaction that uses more than one shard. The rules here are
//   not enough for it, so an implementation must refuse it.
//
// Each action here is one step of one group. Most of them use only one process, or bring
// writes from one process to another. The others need a majority: to start a transaction,
// to answer that a transaction of an older leader is aborted, to start a new leader, and
// to change the processes, the shards, or the entries of a group. A step can depend on
// facts about another group. That group tells them, and keeps them unchanged until the
// step is done.
//
// There are no messages in the model, and no step is ever half done. So no proof can
// check these rules, but an implementation needs them:
//
// - A message that comes late or twice changes nothing. For example, each change of a
//   shard or of a group can have a higher number than the last one. Then a group can
//   refuse all older ones.
// - While a change of a shard waits for a majority, the leader takes no write for this
//   shard. It tells other groups about the change only when a majority has it.
// - The leader checks a write and puts it behind the others in one step. No other write
//   to this shard comes in between.
// - giveUp is one step here, but it needs two groups. The new group first agrees, and
//   from then on keeps its processes. It tells callers to wait only once the old group
//   says that it has given up the shard to it. If the old group says that it has not, or
//   if another group has the shard now, the new one no longer agrees. The old one must
//   ask again, also when the shard has come back to it. Before the leader of the old
//   group says either, it asks a majority. While its giveUp waits for a majority, it says
//   neither, and the new group asks again later.
// - A process agrees to join only one group at a time, and only once it knows that it has
//   left the last one.
// - If a process does not answer in time, the caller goes on as if it had refused.
module kalanjiyam {
  import pezhai.* from "./pezhai"
  import raft.* from "./raft"
  import route.* from "./route"
  import transaction.* from "./transaction"

  var groups: GroupId -> Group
  // The root shard has no shard above it. So its entry is the list that the service
  // outside of the cluster has.
  var root: Entry

  // The shards that some group serves. Any others are on their way to a new group.
  def shards: Set[Shard] = groups.keys().map(g => groups.servedBy(g)).flatten()
  def copiesOf(group: GroupId): Copies = groups.get(group).copies
  // Exactly one group serves the shard.
  def groupOf(shard: Shard): GroupId =
    groups.keys().fold(0, (found, g) =>
      if (groups.servedBy(g).contains(shard)) g else found)
  // There is always exactly one, because a new leader starts with a majority.
  def leaderOf(group: GroupId): Process = {
    val copies = copiesOf(group)
    copies.keys().fold(0, (leader, p) => if (copies.leads(p)) p else leader)
  }
  // The committed writes of the group.
  def committed(group: GroupId): List[Write] =
    copiesOf(group).committedBy(leaderOf(group))
  // The normal records of the shard, in this group. Only a leaf shard has any.
  def contentOf(group: GroupId, shard: Shard): State =
    if (shard.level == 0) committed(group).after().within(shard.range) else Map()
  // What all leaf shards hold together. No client can read all of it at one moment.
  def state: State = combine(groups.keys().map(g =>
    shardsOf(g).map(s => contentOf(g, s))).flatten())
  // The shards whose present content the group has. It serves them, or has given them up
  // and no other group serves them yet.
  def shardsOf(group: GroupId): Set[Shard] = groups.get(group).shards.keys()
    .filter(s => groups.servedBy(group).contains(s) or not(shards.contains(s)))

  // Takes the processes and the shards of each group. The first process leads. No two
  // groups have a process or a shard in common. The highest shard has every key that the
  // store supports, and so have all leaf shards together.
  type Layout = GroupId -> { processes: List[Process], shards: Set[Shard] }
  action initWith(layout: Layout, first: State): bool = {
    pure def processesIn(g) =
      layout.get(g).processes.indices().map(i => layout.get(g).processes[i])
    pure val every = layout.keys().map(g => layout.get(g).shards).flatten()
    // The next shard below this level, and who has it.
    pure def entryBelow(level, key) = {
      val below = every.withKey(key).filter(s => s.level < level)
      val highest = below.filter(s => below.forall(other => s.level >= other.level))
      val none = { level: 0, processes: Set() }
      layout.keys().fold(none, (found, g) =>
        if (layout.get(g).shards.intersect(highest) == Set()) found
        else highest.fold(found, (_, s) =>
          { level: s.level, processes: processesIn(g) }))
    }
    pure val top = every.fold(0, (level, s) => if (s.level > level) s.level else level)
    all {
      groups' = layout.keys().mapBy(g => {
        val leaves = layout.get(g).shards.filter(s => s.level == 0)
        {
          shards: layout.get(g).shards.mapBy(s =>
            if (s.level == 0) Map()
            else s.range.keysIn().mapBy(k => entryBelow(s.level, k))),
          leaving: Map(),
          copies: processesIn(g).mapBy(_ => {
            writes: [
              { id: 0, changes: puts(combine(leaves.map(s => first.within(s.range)))) }
            ],
            leader: layout.get(g).processes[0],
            term: 1,
          }),
        }
      }),
      root' = entryBelow(top + 1, 1),
      noTransactions,
    }
  }
  action setGroup(group: GroupId, new: Group): bool = all {
    groups' = groups.set(group, new),
    root' = root,
  }
  action setCopies(group: GroupId, copies: Copies): bool =
    setGroup(group, { ...groups.get(group), copies: copies })
  action keepGroups = all { groups' = groups, root' = root }
  action unchanged = all { keepGroups, keepTransactions }

  // What clients can ask for.
  //
  // A client finds the group with its key as route.qnt says, and can send its request to
  // any process of the group. One that does not lead refuses, and names a leader.

  // Every transaction starts with one of these, at any key of the shard that it will
  // use. The answer is nextTransaction, the number of the new transaction. A Quint
  // action returns nothing, so a client in a scenario takes it in the same step. A group
  // never uses this number again, also not under a new leader.
  //
  // The answer also has the number of the group. All later requests of the transaction
  // name this group, also after the shard has moved. A process that has joined another
  // group refuses them. So a late request cannot reach the transaction of another client.
  //
  // The snapshot has every write to the shard that was answered before the client asked,
  // and none that starts after the client has the answer. It has no write that still
  // waits, because that one can get lost.
  action beginRead(key: Key): bool = beginAt(key, true)
  // This one can also write, but only once and at its end.
  action beginReadWrite(key: Key): bool = beginAt(key, false)

  // Only for the two above.
  action beginAt(key: Key, readOnly: bool): bool = {
    // At most one leaf shard has the key. While it moves, the client must wait.
    nondet shard = shards.withKey(key).filter(s => s.level == 0).oneOf()
    val group = groupOf(shard)
    val copies = copiesOf(group)
    nondet process = copies.keys().oneOf()
    all {
      // An old leader may not have the latest writes.
      copies.leads(process),
      addTransaction(shard, group, copies.get(process).term,
        copies.committedBy(process).after().within(shard.range), readOnly),
      keepGroups,
    }
  }

  // The answer is contents(id, r).
  action read(id: TransactionId, r: Range): bool = all {
    canUse(id, r),
    trackRead(id, r),
    keepGroups,
  }
  def contents(id: TransactionId, r: Range): State =
    transactions.get(id).snapshot.within(r)

  // Ends the transaction. The leader checks if all that it has read is still true. If
  // not, the transaction is Aborted. If it is, the write waits behind the others that
  // the leader has. It is Committed once a majority has it, and then it makes all of its
  // changes. The transactions that commit are strictly serializable.
  //
  // The check must also look at the writes that still wait, because they commit first.
  // If one of them gets lost, so do all behind it.
  //
  // The leader answers only when it knows the status. A client that gets no answer can
  // ask for the status later, or send the write again. The store makes the changes only
  // once.
  //
  // It removes every key that is in the ranges when it commits, also those that the
  // client has not seen.
  action write(id: TransactionId, changes: Changes): bool =
    writeWatching(id, changes, readSetOf(id))

  // The same, but depends only on the watched ranges, which must be part of what the
  // transaction has read. The rest may have changed. So the client must know that
  // the rest does not matter for its changes.
  action writeWatching(
    id: TransactionId, changes: Changes, watched: Set[Range]
  ): bool = all {
    changes != puts(Map()),
    if (not(isOpen(id))) unchanged else {
      val t = transactions.get(id)
      val copies = copiesOf(t.group)
      // The leader that started the transaction. It need not ask a majority first: if it
      // was replaced, no majority takes the write from it.
      nondet process = copies.keys().filter(p =>
        copies.thinksItLeads(p) and copies.get(p).term == t.term).oneOf()
      // It does not matter if the ranges changed in between and changed back.
      val passes = watched.forall(r =>
        contents(id, r) == copies.get(process).writes.after().within(r))
      all {
        not(t.readOnly),
        changes.removes.forall(r => canUse(id, r)),
        changes.puts.keys().forall(k => canUse(id, only(k))),
        watched.forall(r => hasRead(id, r)),
        setCopies(t.group,
          if (passes) copies.add(process, { id: id, changes: changes }) else copies),
        removeTransactions(Set(id)),
      }
    }
  }

  // What the leader answers for a transaction that has started. Committed and Aborted
  // never change. A new leader knows only the writes. So for a transaction that has not
  // sent its write before, it answers Aborted. It must first ask a majority if it still
  // leads. An old leader may not have the write, although it is committed.
  //
  // The client asks the group where the transaction started, also after the shard has
  // moved to another one. A real group cannot know every status forever. If it does not
  // know one anymore, it must say so, and not answer Aborted.
  def statusOf(id: TransactionId): Status =
    if (groups.keys().exists(g => committed(g).has(id))) Committed
    else if (groups.keys().exists(g => {
      val copy = copiesOf(g).get(leaderOf(g))
      copy.writes.has(id) or isOpen(id) and
        transactions.get(id).group == g and transactions.get(id).term == copy.term
    })) Running
    else Aborted

  // Ends a transaction without a write. Can happen at any time. It stands for a
  // client that is done, and for the timeout of the transaction.
  action endTransaction(id: TransactionId): bool = all {
    removeTransactions(Set(id)),
    keepGroups,
  }

  // What the store does by itself. Clients cannot ask for it, but a scenario must let the
  // first two of these happen.

  // A process gets more writes from one that leads, or still thinks so.
  action copyWrites = {
    nondet group = groups.keys().oneOf()
    val copies = copiesOf(group)
    nondet process = copies.keys().oneOf()
    nondet leader = copies.keys().filter(p => copies.thinksItLeads(p)).oneOf()
    nondet count = 1.to(copies.get(leader).writes.length()).oneOf()
    all {
      copies.canGet(process, leader, count),
      setCopies(group, copies.getWrites(process, leader, count)),
      keepTransactions,
    }
  }

  // A group gets a new leader. This can happen at any time, also while the old one still
  // works, because processes cannot tell a dead leader from a slow one.
  action startLeader = {
    nondet group = groups.keys().oneOf()
    val copies = copiesOf(group)
    nondet process = copies.keys().oneOf()
    nondet majority = copies.voters(process).oneOf()
    all { setCopies(group, copies.elect(process, majority)), keepTransactions }
  }
  // How often this has happened, in all groups together. For the proofs.
  def newLeaders: int = groups.keys().fold(0, (sum, g) =>
    sum + copiesOf(g).newestTerm(copiesOf(g).keys()) - 1)

  // Changes of the shards and of the groups. The store can make each of them at any time.
  // When it should make one is not in the model.

  // Whether the group can agree on a change now.
  def canChange(group: GroupId): bool =
    copiesOf(group).canBecome(copiesOf(group), leaderOf(group))
  // The group that still keeps the shard, after it has given it up. There is at most one.
  def oldGroups(shard: Shard): Set[GroupId] =
    groups.keys().filter(g => groups.get(g).leaving.keys().contains(shard))
  // What all entries of the shard must say if this group serves it.
  def rightEntry(shard: Shard, group: GroupId): Entry =
    { level: shard.level, processes: copiesOf(group).keys() }
  // They are in the next shard above, which can be more than one.
  def isRouted(shard: Shard, group: GroupId): bool =
    if (isRoot(shard)) root == rightEntry(shard, group)
    else shard.range.keysIn().forall(k => groups.keys().exists(g =>
      shardsOf(g).withKey(k).exists(s => s.level > shard.level and
        groups.get(g).shards.get(s).get(k) == rightEntry(shard, group))))
  // The entries in a shard that a group serves.
  def entriesIn(shard: Shard): Entries =
    groups.get(groupOf(shard)).shards.get(shard)
  // The root never moves, splits, or merges. Only the processes of its group change.
  def isRoot(shard: Shard): bool = shard.level == root.level

  // A shard moves to another group in these steps:
  //
  // 1. giveUp: The new group agrees to take the shard. Then the old one stops to serve
  //    it, and aborts all transactions that still use it. From here on, the content of
  //    the shard does not change.
  // 2. takeOver: The new group copies the content, and starts to serve the shard.
  // 3. updateRoute: Each entry of the shard gets the processes of the new group.
  // 4. forget: The old group no longer keeps the shard, and can delete its content.
  //
  // Between 1 and 2, callers must wait. If the new group is down, they wait until it is
  // back.
  action giveUp(shard: Shard, new: GroupId): bool = {
    val old = groups.get(groupOf(shard))
    all {
      groupOf(shard) != new,
      changeShards(groupOf(shard), Set(shard), { ...old, leaving:
        old.leaving.put(shard, { group: new, processes: copiesOf(new).keys() }) }),
    }
  }
  action takeOver(shard: Shard): bool = {
    nondet old = oldGroups(shard).oneOf()
    val new = groups.get(old).leaving.get(shard).group
    val copies = copiesOf(new)
    val leader = leaderOf(new)
    val content = contentOf(old, shard)
    nondet majority = copies.majoritiesWith(leader).oneOf()
    all {
      groups.arrivingAt(new).contains(shard),
      canChange(new),
      groups' = groups.setBy(new, g => {
        ...g,
        shards: g.shards.put(shard, groups.get(old).shards.get(shard)),
        // A higher shard has no content, so this writes nothing for it. The write would
        // remove the records of leaf shards that the group has. A leaf shard needs no
        // write if the group still has the same content from before.
        copies: if (contentOf(new, shard) == content) copies
          else copies.giveTo(majority, copies.add(leader, {
            id: 0, changes: { removes: Set(shard.range), puts: content }
          }).get(leader)),
      })
      // From now on, nothing uses the entries that the old group has. Without them, the
      // checker has fewer states to look at.
      .setBy(old, g => { ...g, shards: g.shards.set(shard, Map()) }),
      root' = root,
      keepTransactions,
    }
  }
  action forget(shard: Shard): bool = {
    nondet old = oldGroups(shard).oneOf()
    val group = groups.get(old)
    all {
      isRouted(shard, group.leaving.get(shard).group),
      canChange(old),
      setGroup(old, { ...group,
        shards: group.shards.without(shard), leaving: group.leaving.without(shard)
      }),
      keepTransactions,
    }
  }

  // An entry gets the present processes of the group that now serves the shard. That
  // group asks for this, and the group that serves the shard above does it. For the root,
  // the service outside of the cluster does it. Only an entry for this level can change.
  // So while the shard directly above is on its way, this waits.
  //
  // An implementation can use a transaction. It must end before its entry goes to another
  // shard, also when a level is added or removed. But the check of the transaction does
  // not stop an old change that comes late, because the entry can have changed back.
  action updateRoute(shard: Shard, key: Key): bool = {
    val right = rightEntry(shard, groupOf(shard))
    all {
      shard.range.covers(key),
      if (isRoot(shard)) all { root != right, root' = right, groups' = groups }
      else {
        nondet above = shards.withKey(key).filter(s => s.level > shard.level and
          entriesIn(s).get(key).level == shard.level and
          entriesIn(s).get(key) != right).oneOf()
        val group = groups.get(groupOf(above))
        all {
          canChange(groupOf(above)),
          setGroup(groupOf(above), { ...group,
            shards: group.shards.set(above, entriesIn(above).set(key, right)) }),
        }
      },
      keepTransactions,
    }
  }

  // A shard splits, or merges with the next one, only inside of its group. So its data
  // stays where it is, and all entries stay right, because they name the processes
  // and not the shard. To merge shards of two groups, one of them must move first.
  action split(shard: Shard, key: Key): bool = {
    val group = groups.get(groupOf(shard))
    val entries = entriesIn(shard)
    val first = { ...shard, range: { begin: shard.range.begin, end: key } }
    val second = { ...shard, range: { begin: key, end: shard.range.end } }
    all {
      shard.range.begin < key and key < shard.range.end,
      changeShards(groupOf(shard), Set(shard), { ...group,
        shards: group.shards.without(shard)
          .put(first, entries.keys().filter(k => k < key).mapBy(k => entries.get(k)))
          .put(second, entries.keys().filter(k => k >= key).mapBy(k => entries.get(k)))
      }),
    }
  }
  action merge(first: Shard, second: Shard): bool = {
    val group = groups.get(groupOf(first))
    val both = { ...first, range: { begin: first.range.begin, end: second.range.end } }
    val more = entriesIn(second)
    all {
      first.level == second.level and first.range.end == second.range.begin,
      groupOf(first) == groupOf(second),
      changeShards(groupOf(first), Set(first, second), { ...group,
        shards: group.shards.without(first).without(second).put(both, more.keys()
          .fold(entriesIn(first), (some, k) => some.put(k, more.get(k))))
      }),
    }
  }

  // Only for giveUp, split, and merge. The last move of these shards must be over.
  // Without this, callers could miss a shard.
  action changeShards(group: GroupId, changed: Set[Shard], new: Group): bool = all {
    changed.forall(s => oldGroups(s) == Set() and not(isRoot(s))),
    canChange(group),
    setGroup(group, new),
    // A leader that was replaced does not know of the change. Its transactions can still
    // read their snapshots, but no longer commit.
    removeTransactions(transactions.keys().filter(id => and {
      changed.contains(transactions.get(id).shard),
      transactions.get(id).group == group,
      transactions.get(id).term == copiesOf(group).get(leaderOf(group)).term,
    })),
  }

  // Any step of these changes, except giveUp. For the proofs.
  action rearrange = {
    nondet shard = groups.keys().map(g => groups.get(g).shards.keys()).flatten().oneOf()
    nondet second = shards.oneOf()
    nondet key = shard.range.keysIn().oneOf()
    any {
      takeOver(shard),
      forget(shard),
      all {
        shards.contains(shard),
        any { updateRoute(shard, key), split(shard, key), merge(shard, second) },
      },
    }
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
    all {
      canChange(id),
      setGroup(id, { ...group,
        shards: group.shards.keys().mapBy(s => {
          val entries = group.shards.get(s)
          entries.keys().mapBy(k => if (covered.contains(k) and above(id, k).contains(s))
            here else entries.get(k))
        }).put(shard, covered.mapBy(k =>
          above(id, k).fold(here, (_, s) => group.shards.get(s).get(k))))
      }),
      keepTransactions,
    }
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
      canChange(groupOf(shard)),
      setGroup(groupOf(shard), { ...group,
        shards: group.shards.without(shard).keys().mapBy(s =>
          group.shards.get(s).keys().mapBy(k =>
            if (isAbove(s, k)) entriesIn(shard).get(k) else group.shards.get(s).get(k)))
      }),
      keepTransactions,
    }
  }

  // A process joins a group, or leaves it. Then the entries of all shards of the group
  // must change too. They can be in other groups, so this takes more steps. Until then,
  // the entries are out of date.
  action join(group: GroupId, process: Process): bool = {
    val copies = copiesOf(group)
    val leader = leaderOf(group)
    all {
      groups.keys().forall(g => not(copiesOf(g).keys().contains(process))),
      changeTo(group, copies.addProcess(process, leader)),
    }
  }
  // A leader must let another process lead before it can leave.
  action leave(group: GroupId, process: Process): bool =
    changeTo(group, copiesOf(group).removeProcess(process))

  // Only for the two above. The group first waits until all entries name its present
  // processes, also the list for the root. It also waits for the end of every move that
  // it takes part in, because the other group knows its present processes too. Without
  // this, callers could get only processes that have left.
  action changeTo(group: GroupId, changed: Copies): bool = all {
    groups.get(group).leaving == Map() and groups.arrivingAt(group) == Set(),
    groups.servedBy(group).forall(s => isRouted(s, group) and oldGroups(s) == Set()),
    copiesOf(group).canBecome(changed, leaderOf(group)),
    setCopies(group, changed),
    keepTransactions,
  }
}
