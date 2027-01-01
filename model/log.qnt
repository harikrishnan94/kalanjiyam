// LOG: the one log that a process group agrees on.
//
// Simple model. transaction.qnt uses it. raft_promises.qnt proves that the real processes
// in raft.qnt act like this.
//
// THE STORY
//
// Everything that a group agrees on is an entry in one log: the writes of clients, and
// what the group changes itself, for example its shards. The first entries are committed.
// They never get lost. The entries after them wait until a majority of the processes has
// them, and a new leader can lose them.
//
//   entries           [A, B, C]
//   committedCount    2             A and B are committed, and C waits.
//   leaderTerm        1             The first leader.
//
// If a new leader comes now, C is lost:
//
//   entries           [A, B]
//   committedCount    2
//   leaderTerm        2
//
// So a leader must tell nobody about an entry that still waits. To read, a leader first
// asks a majority whether it is still the leader. Then it answers from the committed
// entries.
//
// So transaction.qnt, which uses this log, must live with two things: an entry that
// waits, and a new leader.
//
// This model leaves out only the processes and their copies of the log.
module log {

  // ===== 1. WHAT THE DATA LOOKS LIKE =====

  // What an entry holds makes no difference here. So its type is open.
  type Log[entry] = {
    entries: List[entry],
    // How many entries are committed, counted from the start of the log.
    committedCount: int,
    // The number of the present leader. Each new leader has a higher one.
    leaderTerm: int,
  }

  // A log with its first leader. All these entries are committed.
  pure def newLog(firstEntries: List[entry]): Log[entry] =
    { entries: firstEntries, committedCount: firstEntries.length(), leaderTerm: 1 }

  // ===== 2. QUESTIONS: these change nothing =====

  pure def committedEntries(log: Log[entry]): List[entry] =
    log.entries.slice(0, log.committedCount)

  // Entries commit in their order, and a committed entry stays committed.
  pure def canCommitUpTo(log: Log[entry], count: int): bool =
    log.committedCount <= count and count <= log.entries.length()

  // ===== 3. THE STEPS: each one takes the old log and returns the new one =====

  // The leader with this term adds an entry. It waits behind all others. If there is a
  // newer leader by now, the entry gets lost, and the log stays as it is.
  pure def logAfterAppend(log: Log[entry], term: int, newEntry: entry): Log[entry] =
    if (term == log.leaderTerm) { ...log, entries: log.entries.append(newEntry) }
    else log

  // The first entries, up to this count, are committed now.
  pure def logAfterCommit(log: Log[entry], count: int): Log[entry] =
    { ...log, committedCount: count }

  // A new leader comes, and all entries that waited are lost. In a real group, it can
  // keep some of them. That is the same as if these were committed just before.
  pure def logAfterLeaderChange(log: Log[entry]): Log[entry] =
    { ...log, entries: committedEntries(log), leaderTerm: log.leaderTerm + 1 }

  // ===== 4. WHICH STEPS ARE ALLOWED =====

  // Whether the log can change from the old one to the new one like this: some more
  // entries are committed, or none. After that, there can be a new leader.
  //
  // This does not check logAfterAppend, because it cannot know whether a leader really
  // got this entry. Who uses this check must show that separately.
  pure def isAllowedLogStep(old: Log[entry], new: Log[entry]): bool = {
    val afterCommit = logAfterCommit(old, new.committedCount)
    and {
      canCommitUpTo(old, new.committedCount),
      new == afterCommit or new == logAfterLeaderChange(afterCommit),
    }
  }
}
