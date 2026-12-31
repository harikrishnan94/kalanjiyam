// Real model: the copies of one process group. They act like log.qnt. copies_proof.qnt
// has the proof.
//
// Each process of a group has a copy of all its shards. Raft keeps the copies the same.
// So the group acts like one process, as long as a majority of its processes works.
//
// Taken as true, because Raft is known to do it. So there are no votes and no messages:
//
// - A term has at most one leader, and each new leader has a higher term.
// - A copy gets the entries of its leader in order, from the first one on, without gaps.
// - A new leader starts to work only when a majority has all of its entries. In Raft, it
//   first adds an empty one to find this out.
// - A leader that asks a majority finds out if there is a newer one.
// - One process at a time joins or leaves. The change stands in the list like an entry,
//   so everything before it is committed first. In Raft, each process counts with the new
//   group as soon as it has the change, and so it needs the rule with one at a time. Here
//   all do this at one moment, when a majority of the new group has the change. So no
//   proof here can show that Raft needs the rule.
// - A process that has left does not lead, unless it joins again.
//
// Each step takes only some of the processes. One that is down or cut off takes no part.
// It can take part again later, with what it holds.
//
// The leader must check every change of the group against its whole list, also against
// the entries that wait. For example, a group must not change its processes while a move
// of one of its shards waits.
module copies {
  import pezhai.* from "./pezhai"

  type Copies = Process -> Copy

  pure def isMajority(copies: Copies, some: Set[Process]): bool =
    2 * some.size() > copies.keys().size()
  pure def majoritiesWith(copies: Copies, process: Process): Set[Set[Process]] =
    copies.keys().powerset().filter(some =>
      some.contains(process) and copies.isMajority(some))
  pure def newestTerm(copies: Copies, some: Set[Process]): int =
    some.map(p => copies.get(p).term)
      .fold(0, (newest, term) => if (term > newest) term else newest)

  // An old leader still thinks so until it hears from a newer one.
  pure def thinksItLeads(copies: Copies, process: Process): bool =
    copies.get(process).leader == process
  // Who leads, as this process answers. If it thinks that it leads itself, it first asks
  // a majority. So an old leader finds out here who has replaced it. This is a set
  // because each majority could give another answer.
  pure def leaderFrom(copies: Copies, process: Process): Set[Process] =
    if (not(copies.thinksItLeads(process))) Set(copies.get(process).leader)
    else copies.majoritiesWith(process).map(some =>
      some.filter(p => copies.get(p).term == copies.newestTerm(some))
        .map(p => copies.get(p).leader)).flatten()
  pure def leads(copies: Copies, process: Process): bool =
    copies.leaderFrom(process) == Set(process)

  // Whether a caller that asks this process, and the leader that it names, reaches the
  // real leader. The caller must also ask others if needed: some may have left the group,
  // and some may name a leader that has.
  pure def leadsCaller(copies: Copies, process: Process): bool =
    copies.leaderFrom(process).forall(leader =>
      copies.keys().contains(leader) and copies.leads(leader))

  // Whether a majority has heard from this leader, and has this many of its entries.
  pure def majorityHas(copies: Copies, leader: Process, count: int): bool =
    copies.isMajority(copies.keys().filter(p =>
      copies.get(p).term == copies.get(leader).term and
        copies.get(p).writes.length() >= count))
  // How many entries of a leader are committed.
  pure def committedBy(copies: Copies, leader: Process): int =
    copies.get(leader).writes.indices().filter(i => copies.majorityHas(leader, i + 1))
      .size()

  // The majorities that can make a process the leader. No other process in them has
  // entries from a newer leader, or more entries from the same leader. So a new leader
  // always has every committed entry.
  pure def voters(copies: Copies, process: Process): Set[Set[Process]] =
    copies.majoritiesWith(process).filter(some => some.forall(p => or {
      copies.get(p).term < copies.get(process).term,
      copies.get(p).term == copies.get(process).term and
        copies.get(p).writes.length() <= copies.get(process).writes.length(),
    }))

  // A new process starts with all that the leader has. Only then does it count. So a
  // change never waits for it.
  pure def including(copies: Copies, process: Process, leader: Process): Copies =
    copies.put(process, copies.get(leader))

  var copies: Copies
  // A change of the processes that waits stands in the list behind this many entries. If
  // none waits, this is NO_CHANGE.
  var change: int
  pure val NO_CHANGE = -1

  // A leader gets a write from a client, or makes an entry itself. It waits behind all
  // others that the leader has.
  action addEntry(leader: Process, entry: Write): bool = all {
    copies.thinksItLeads(leader),
    copies' = copies.setBy(leader, copy =>
      { ...copy, writes: copy.writes.append(entry) }),
    change' = change,
  }
  // A process gets more entries from a leader, up to this number of them.
  action getEntries(process: Process, leader: Process, count: int): bool = {
    val old = copies.get(process)
    val new = copies.get(leader)
    all {
      copies.thinksItLeads(leader),
      old.term < new.term or (old.term == new.term and old.writes.length() < count),
      copies' = copies.set(process, { ...new, writes: new.writes.slice(0, count) }),
      change' = change,
    }
  }
  action startLeader(process: Process): bool = {
    nondet majority = copies.voters(process).oneOf()
    val old = copies.get(process)
    val new = { ...old, leader: process, term: old.term + 1 }
    all {
      copies' = copies.keys().mapBy(p =>
        if (majority.contains(p)) new else copies.get(p)),
      change' = change,
    }
  }

  // A process joins or leaves in two steps. First the leader puts the change in its list.
  // An old leader can do so too, but its change never gets a majority. So the model
  // leaves that out. A new leader can have the change in its list too, and then it goes
  // on with it. If not, it can ask again.
  action askForChange(leader: Process): bool = all {
    copies.leads(leader),
    copies' = copies,
    change' = copies.get(leader).writes.length(),
  }
  // The change is done once a majority of the new group has it, and everything that is
  // before it or is committed. Entries behind it can still wait. So clients that always
  // write do not hold it up.
  action join(process: Process, leader: Process): bool = all {
    not(copies.keys().contains(process)),
    changeProcesses(leader, copies.including(process, leader)),
  }
  action leave(process: Process, leader: Process): bool = all {
    copies.keys().contains(process),
    changeProcesses(leader,
      copies.keys().exclude(Set(process)).mapBy(p => copies.get(p))),
  }
  action changeProcesses(leader: Process, changed: Copies): bool = all {
    change != NO_CHANGE and copies.leads(leader),
    changed.keys().contains(leader),
    changed.majorityHas(leader, change),
    changed.majorityHas(leader, copies.committedBy(leader)),
    copies' = changed,
    change' = NO_CHANGE,
  }
}
