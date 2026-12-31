// Proof for copies.qnt: it acts like log.qnt. The sizes are at the end.
module copies_promises {
  import pezhai.* from "./pezhai"
  import log.* from "./log"
  import copies.* from "./copies"

  // The group starts with this many processes.
  const FIRST_ONES: int
  // These can be in the group.
  const PROCESSES: Set[Process]
  // The checker needs an end to these two.
  const ENTRIES: int
  const LEADERS: int

  // What the group looked like one step before.
  var last: Log[Write]
  // The entry that a leader got in the last step, and the term of this leader. The term
  // is 0 if there was none.
  var given: { entry: Write, term: int }
  // The change of the processes that waited one step before.
  var lastChange: int
  var nextEntry: int

  // The list that the group looks like: the one of its leader.
  def whole: Log[Write] = {
    val leader = copies.keys().filter(p => copies.leads(p)).fold(0, (_, p) => p)
    { entries: copies.get(leader).writes, committed: copies.committedBy(leader),
      term: copies.get(leader).term }
  }

  // Exactly one process leads. Others can think so, but they find out when they ask a
  // majority. So a leader that has asked one can answer from the committed entries.
  val oneLeads = copies.keys().filter(p => copies.leads(p)).size() == 1
  // No committed entry gets lost, or changes its place.
  val committedStays = and {
    last.committed <= whole.committed,
    last.committedOnes() == whole.entries.slice(0, last.committed),
  }
  // A leader can get an entry and have it committed in one step, if it is alone. So give
  // comes first, and then the other steps.
  val actsLikeTheLog = {
    val before = if (given.term == 0) last else last.give(given.term, given.entry)
    before.isLogStep(whole)
  }
  // transactions.qnt uses the steps of the log. So isLogStep must refuse what these can
  // never do.
  val isLogStepIsRight = and {
    not(whole.isLogStep(whole.give(whole.term, entry(0)))),
    0.to(whole.entries.length()).forall(count => {
      val more = whole.commitTo(count)
      whole.isLogStep(more) == whole.canCommitTo(count) and
        whole.isLogStep(more.replaceLeader()) == whole.canCommitTo(count)
    }),
  }

  // Once the processes have changed, all that stood before the change is committed.
  val nothingIsOvertaken = change == NO_CHANGE implies lastChange <= whole.committed

  // Less than half of the processes can be lost for good. The others can always choose a
  // leader. Then all of its entries are committed. It is enough to look at the most that
  // can be lost.
  val othersCanGoOn = copies.keys().powerset()
    .filter(lost => 2 * lost.size() < copies.keys().size() and
      2 * lost.size() + 2 >= copies.keys().size())
    .forall(lost => copies.keys().exists(p =>
      copies.voters(p).exists(some => some.intersect(lost) == Set())))
  // finding.qnt takes this as true: a caller reaches the leader if the processes that it
  // does not ask are too few for a majority. It is true if a majority leads it there.
  val leaderIsFound =
    copies.isMajority(copies.keys().filter(p => copies.leadsCaller(p)))
  // Everything that a majority of the group has, also has a majority together with a new
  // process. So a process that joins never holds up the change.
  val joinIsNotHeldUp = copies.keys().filter(p => copies.leads(p)).forall(leader =>
    0.to(copies.get(leader).writes.length()).forall(count =>
      copies.majorityHas(leader, count) implies
        copies.including(0, leader).majorityHas(leader, count)))
  val safe = and { oneLeads, committedStays, actsLikeTheLog, isLogStepIsRight,
    nothingIsOvertaken, othersCanGoOn, leaderIsFound, joinIsNotHeldUp }

  // The entries have only a number. Nothing here depends on what is in them.
  pure def entry(id: int): Write = { id: id, changes: puts(Map()) }
  pure val NONE = { entry: entry(0), term: 0 }

  action start = all {
    copies' = 1.to(FIRST_ONES).mapBy(_ => { writes: [], leader: 1, term: 1 }),
    change' = NO_CHANGE,
    last' = startLog([]),
    lastChange' = NO_CHANGE,
    given' = NONE,
    nextEntry' = 1,
  }
  action step = all {
    last' = whole,
    lastChange' = change,
    any {
      {
        nondet leader = copies.keys().oneOf()
        all {
          nextEntry <= ENTRIES,
          addEntry(leader, entry(nextEntry)),
          given' = { entry: entry(nextEntry), term: copies.get(leader).term },
          nextEntry' = nextEntry + 1,
        }
      },
      all { goesOn, given' = NONE, nextEntry' = nextEntry },
    },
  }
  action goesOn = {
    nondet process = PROCESSES.oneOf()
    nondet leader = copies.keys().oneOf()
    any {
      {
        nondet count = 0.to(copies.get(leader).writes.length()).oneOf()
        all { copies.keys().contains(process), getEntries(process, leader, count) }
      },
      all {
        process == leader and copies.newestTerm(copies.keys()) <= LEADERS,
        startLeader(process),
      },
      all { PROCESSES.size() > FIRST_ONES, any {
        all { process == leader, askForChange(leader) },
        join(process, leader),
        leave(process, leader),
      } },
    }
  }
}

// The proofs. Each one goes through every case for its numbers. LEADERS is how many new
// leaders there are after the first one.

// 4 processes, 3 entries, and 3 new leaders.
module copies_four {
  import copies_promises(
    FIRST_ONES = 4, PROCESSES = 1.to(4), ENTRIES = 3, LEADERS = 3).*
}

// 5 processes, 2 entries, and 2 new leaders.
module copies_five {
  import copies_promises(
    FIRST_ONES = 5, PROCESSES = 1.to(5), ENTRIES = 2, LEADERS = 2).*
}

// 3 processes at first. Then they join and leave, so that there are 1 to 4. 2 entries,
// and 2 new leaders.
module copies_joins {
  import copies_promises(
    FIRST_ONES = 3, PROCESSES = 1.to(4), ENTRIES = 2, LEADERS = 2).*
}

// The same with 4 at first, up to 5 processes, and 1 entry.
module copies_joins_five {
  import copies_promises(
    FIRST_ONES = 4, PROCESSES = 1.to(5), ENTRIES = 1, LEADERS = 2).*
}
