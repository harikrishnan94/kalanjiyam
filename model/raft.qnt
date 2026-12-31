// The copies of one process group, which Raft keeps the same. So a group acts like one
// process, as long as a majority of its processes works.
//
// Taken as true, because Raft is known to do it. So there are no votes or messages here:
//
// - A term has at most one leader, and each new leader has a higher term.
// - A copy gets the writes of its leader in order, from the first one on, without gaps.
// - A write is committed once a majority has it from the same leader. Until then it
//   waits, and can be lost with its leader.
// - A new leader has every committed write. It starts to work only when a majority has
//   all of its writes. In Raft, it first adds an empty write to find this out.
// - A leader that asks a majority finds out if there is a newer one.
// - The group agrees on its processes, its shards, and its ROUTE entries like on a write.
//   So such a change waits behind all writes before it, and every later leader knows it.
// - One process at a time joins or leaves. One that has left does not lead, unless it
//   joins again.
//
// Each step takes only some of the processes. One that is down or cut off takes no part.
// It can take part again later, with what it holds.
module raft {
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

  // Whether a caller reaches the leader if it asks these processes, and each leader that
  // they name. It must ask all of them if needed: some may have left the group, and some
  // may name a leader that has.
  pure def leadTo(copies: Copies, asked: Set[Process]): bool =
    asked.intersect(copies.keys()).exists(p => copies.leaderFrom(p).forall(leader =>
      copies.keys().contains(leader) and copies.leads(leader)))

  // The writes of a leader that a majority also has from it.
  pure def committedBy(copies: Copies, leader: Process): List[Write] = {
    val copy = copies.get(leader)
    copy.writes.slice(0, copy.writes.indices().filter(i =>
      copies.isMajority(copies.keys().filter(p =>
        copies.get(p).term == copy.term and copies.get(p).writes.length() > i))
    ).size())
  }

  // A leader takes a write. It waits behind all others that the leader has.
  pure def add(copies: Copies, leader: Process, write: Write): Copies =
    copies.setBy(leader, copy => { ...copy, writes: copy.writes.append(write) })
  pure def giveTo(copies: Copies, some: Set[Process], new: Copy): Copies =
    copies.keys().mapBy(p => if (some.contains(p)) new else copies.get(p))

  // A process gets more writes from a leader, up to this number of them.
  pure def canGet(copies: Copies, process: Process, leader: Process, count: int): bool = {
    val old = copies.get(process)
    or {
      old.term < copies.get(leader).term,
      old.term == copies.get(leader).term and old.writes.length() < count,
    }
  }
  pure def getWrites(
    copies: Copies, process: Process, leader: Process, count: int
  ): Copies = {
    val copy = copies.get(leader)
    copies.set(process, { ...copy, writes: copy.writes.slice(0, count) })
  }

  // The majorities that can make a process the leader. No other process in them has
  // writes from a newer leader, or more writes from the same leader. So a new leader
  // always has every committed write.
  pure def voters(copies: Copies, process: Process): Set[Set[Process]] =
    copies.majoritiesWith(process).filter(some => some.forall(p => or {
      copies.get(p).term < copies.get(process).term,
      copies.get(p).term == copies.get(process).term and
        copies.get(p).writes.length() <= copies.get(process).writes.length(),
    }))

  pure def elect(copies: Copies, process: Process, majority: Set[Process]): Copies =
    copies.giveTo(majority, {
      ...copies.get(process), leader: process, term: copies.newestTerm(majority) + 1
    })

  // A new process starts with all that the leader has. Only then does it count.
  pure def addProcess(copies: Copies, process: Process, leader: Process): Copies =
    copies.put(process, copies.get(leader))
  pure def removeProcess(copies: Copies, process: Process): Copies =
    copies.keys().exclude(Set(process)).mapBy(p => copies.get(p))
  // The leader can change the group to these copies. A majority of them must have all of
  // its writes.
  pure def canBecome(copies: Copies, changed: Copies, leader: Process): bool = and {
    copies.leads(leader),
    changed.keys().contains(leader),
    changed.committedBy(leader) == changed.get(leader).writes,
  }
}
