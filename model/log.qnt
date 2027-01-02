// LOG: the one log that a process group agrees on, seen from outside.
//
// Simple model. It is the contract of the log with everyone who calls it. For each call,
// it says what must be true before, and what is true after. It does not say how this is
// done. raft_promises.qnt proves that the real processes in raft.qnt keep this contract.
// transaction.qnt uses it.
//
// THE STORY
//
// Everything that a group agrees on is an entry in one log: the writes of clients, and
// what the group changes itself, for example its shards. An entry goes through three
// steps, always in this order:
//
//   1. in the log    The leader has added it. It waits, and can still get lost.
//   2. durable       It never gets lost. This is true from that moment on, also if nobody
//                    has noticed it yet.
//   3. visible       A leader has learned that it is durable. Only now a leader uses it
//                    in an answer.
//
//   entries           [A, B, C]
//   durableCount      2             A and B are durable, and C waits.
//   visibleCount      1             The leader knows only of A that it is durable.
//   leaderTerm        1             The first leader.
//
// If a new leader comes now, C is lost. B is not, and the new leader can make it visible:
//
//   entries           [A, B]
//   durableCount      2
//   visibleCount      1
//   leaderTerm        2
//
// WHO CALLS IT: a leader of the group. It has a term, which is its number. An old leader
// can call too, because it may not know yet that there is a newer one.
//
//   append    adds an entry
//   read      gives the visible entries
//
// WHAT HAPPENS WITHOUT A CALL: entries get durable, entries get visible, and a new leader
// comes. Each of these can happen at any time.
//
// Whether an entry ever gets durable or visible is not in the contract.
//
// Raft calls a durable entry committed. But for a client, its transaction is committed
// only when the write is visible. So this file says durable and visible, and it never
// says committed.
module log {

  // ===== 1. WHAT A CALLER CAN SEE =====

  // What an entry holds makes no difference here. So its type is open.
  type Log[entry] = {
    // A read shows the visible ones. The others can show up in a later read.
    entries: List[entry],
    // How many entries are durable, counted from the start of the log. No call gives this
    // number. But a caller relies on it: these entries are still there after a new leader
    // has come.
    durableCount: int,
    // How many entries are visible, counted from the start of the log. Never more than
    // the durable ones. A read shows exactly these.
    visibleCount: int,
    // The term of the present leader. Each new leader has a higher one. An old leader
    // finds this out when it asks a majority. It cannot read, and its appends get lost.
    leaderTerm: int,
  }

  // A log with its first leader. All these entries are durable and visible.
  pure def newLog(firstEntries: List[entry]): Log[entry] = {
    entries: firstEntries,
    durableCount: firstEntries.length(),
    visibleCount: firstEntries.length(),
    leaderTerm: 1,
  }

  pure def durableEntries(log: Log[entry]): List[entry] =
    log.entries.slice(0, log.durableCount)

  pure def visibleEntries(log: Log[entry]): List[entry] =
    log.entries.slice(0, log.visibleCount)

  // ===== 2. THE CALLS OF A LEADER =====

  // --- APPEND ---
  //
  // BEFORE  Nothing. A leader cannot know whether there is a newer one.
  // AFTER   If the caller is still the leader, the entry waits behind all others. If not,
  //         the entry gets lost, and the log stays as it is.
  //
  // The caller gets back the place of its entry: log.entries.length(), from before the
  // call. This does not say that the entry is safe. The caller knows that only when a
  // read shows the entry at this place. The place counts only if the caller still leads.
  // An old leader gets some number too, but it means nothing.

  pure def logAfterAppend(log: Log[entry], term: int, newEntry: entry): Log[entry] =
    if (term == log.leaderTerm) { ...log, entries: log.entries.append(newEntry) }
    else log

  // --- READ ---
  //
  // BEFORE  The caller is still the leader. It must find this out first.
  // AFTER   Nothing changes. The caller gets visibleEntries(log), and no others. So it
  //         tells nobody about an entry that can still get lost.
  //
  // A read shows all entries that any read before it has shown, also if there is a new
  // leader now. A new leader does not know which ones these are. So a real one makes all
  // of its entries visible before its first read.

  pure def canReadLog(log: Log[entry], term: int): bool = term == log.leaderTerm

  // ===== 3. WHAT HAPPENS WITHOUT A CALL =====
  //
  // As with a call: if it is not allowed, then nothing changes.

  // --- ENTRIES GET DURABLE ---
  //
  // BEFORE  The log has this many entries, and no fewer than these are durable already.
  // AFTER   The first entries, up to this count, are durable.
  //
  // So entries get durable in their order, and a durable entry stays durable.

  pure def canBeDurableUpTo(log: Log[entry], count: int): bool =
    log.durableCount <= count and count <= log.entries.length()

  pure def logAfterDurableUpTo(log: Log[entry], count: int): Log[entry] =
    if (not(canBeDurableUpTo(log, count))) log
    else { ...log, durableCount: count }

  // --- ENTRIES GET VISIBLE ---
  //
  // BEFORE  This many entries are durable, and no fewer than these are visible already.
  // AFTER   The first entries, up to this count, are visible.
  //
  // So entries get visible in their order, and a visible entry stays visible.

  pure def canBeVisibleUpTo(log: Log[entry], count: int): bool =
    log.visibleCount <= count and count <= log.durableCount

  pure def logAfterVisibleUpTo(log: Log[entry], count: int): Log[entry] =
    if (not(canBeVisibleUpTo(log, count))) log
    else { ...log, visibleCount: count }

  // --- A NEW LEADER COMES ---
  //
  // BEFORE  Nothing.
  // AFTER   The durable entries are still there, and all others are lost. The term is
  //         higher, so the last leader can no longer append or read.
  //
  // A real group can keep some entries that were not durable. That is the same as if
  // these got durable just before.

  pure def logAfterLeaderChange(log: Log[entry]): Log[entry] =
    { ...log, entries: durableEntries(log), leaderTerm: log.leaderTerm + 1 }
}
