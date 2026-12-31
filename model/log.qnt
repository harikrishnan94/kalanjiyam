// Simple model: the list of one process group. copies_proof.qnt proves that the real
// copies act like this.
//
// Everything that a group agrees on is in one list: the writes of clients, and what the
// group itself changes, for example its shards. The first entries are committed. The
// others wait until a majority has them, and a new leader can lose them. So a leader must
// tell nobody about an entry that waits.
//
// To read, a leader first asks a majority if it still leads. Then it answers from the
// committed entries.
//
// This leaves out only the processes and their copies. The layer above, transactions.qnt,
// must live with both things that can happen here: an entry that waits, and a new leader.
module log {
  // What an entry holds makes no difference here.
  type Log[entry] = {
    entries: List[entry],
    // How many of them are committed.
    committed: int,
    // Each new leader has a higher term.
    term: int,
  }
  pure def startLog(first: List[entry]): Log[entry] =
    { entries: first, committed: first.length(), term: 1 }
  pure def committedOnes(log: Log[entry]): List[entry] =
    log.entries.slice(0, log.committed)

  // The steps.

  // The leader of this term gets an entry. It waits behind all others. If there is a
  // newer leader, the entry gets lost.
  pure def give(log: Log[entry], term: int, new: entry): Log[entry] =
    if (term == log.term) { ...log, entries: log.entries.append(new) } else log
  // Now this many are committed. No entry is committed before the ones in front of it.
  pure def canCommitTo(log: Log[entry], count: int): bool =
    log.committed <= count and count <= log.entries.length()
  pure def commitTo(log: Log[entry], count: int): Log[entry] =
    { ...log, committed: count }
  // The new leader loses everything that waits. In a real group it can also keep some of
  // it. That is the same as if these were committed just before.
  pure def replaceLeader(log: Log[entry]): Log[entry] =
    { ...log, entries: log.committedOnes(), term: log.term + 1 }

  // Whether the new list comes from the old one like this: more entries are committed, or
  // none, and then there can be a new leader. This is not about give, because it cannot
  // know if a leader got this entry. The layer below must show that itself.
  pure def isLogStep(old: Log[entry], new: Log[entry]): bool = {
    val more = old.commitTo(new.committed)
    old.canCommitTo(new.committed) and (new == more or new == more.replaceLeader())
  }
}
