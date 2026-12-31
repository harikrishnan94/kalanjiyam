// Proof for raft.qnt: it acts like log.qnt. The sizes are at the end.
module raft_promises {
  import pezhai.* from "./pezhai"
  import log.* from "./log"
  import raft.* from "./raft"

  // The group starts with this many processes.
  const FIRST_ONES: int
  // These can be in the group.
  const PROCESSES: Set[Process]
  // The checker needs an end to these two.
  const ENTRIES: int
  const NEW_LEADERS: int

  // What the group looked like one step before.
  var last: Log[Write]
  // The entry that a leader got in the last step, and the term of this leader. The term
  // is 0 if there was none.
  var given: { entry: Write, term: int }
  // The processes one step before, and the change of them that waited then.
  var lastProcesses: Set[Process]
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
  // transaction.qnt uses the steps of the log. So isLogStep must refuse what these can
  // never do.
  val isLogStepIsRight = and {
    not(whole.isLogStep(whole.give(whole.term, NONE.entry))),
    0.to(whole.entries.length()).forall(count => {
      val more = whole.commitTo(count)
      whole.isLogStep(more) == whole.canCommitTo(count) and
        whole.isLogStep(more.replaceLeader()) == whole.canCommitTo(count)
    }),
  }

  // When the processes change, all that stood before the change is committed.
  val haveChanged = copies.keys() != lastProcesses
  val nothingIsOvertaken = haveChanged implies lastChange <= whole.committed
  // The group takes part in no move then, and no move waits in the list. route.qnt takes
  // this as true.
  val noMoveMeanwhile = haveChanged implies
    whole.committed.to(whole.entries.length()).forall(count =>
      not(whole.entries.slice(0, count).isInMove()))

  // Less than half of the processes can be lost for good. The others can always choose a
  // leader. Then all of its entries are committed. It is enough to look at the most that
  // can be lost.
  val processesCanBeLost = copies.keys().powerset()
    .filter(lost => 2 * lost.size() < copies.keys().size() and
      2 * lost.size() + 2 >= copies.keys().size())
    .forall(lost => copies.keys().exists(p =>
      copies.voters(p).exists(some => some.intersect(lost) == Set())))
  // route.qnt takes this as true: a caller reaches the leader if the processes that it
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
    nothingIsOvertaken, noMoveMeanwhile, processesCanBeLost, leaderIsFound,
    joinIsNotHeldUp }

  pure val NONE = { entry: { id: 0, inMove: false }, term: 0 }

  pure val canJoin = PROCESSES.size() > FIRST_ONES

  action start = all {
    copies' = 1.to(FIRST_ONES).mapBy(_ => { writes: [], leader: 1, term: 1 }),
    change' = NO_CHANGE,
    last' = startLog([]),
    lastProcesses' = 1.to(FIRST_ONES),
    lastChange' = NO_CHANGE,
    given' = NONE,
    nextEntry' = 1,
  }
  action step = all {
    last' = whole,
    lastProcesses' = copies.keys(),
    lastChange' = change,
    any {
      {
        nondet leader = copies.keys().oneOf()
        // Moves make no difference if the processes stay the same.
        nondet inMove = (if (canJoin) Set(true, false) else Set(false)).oneOf()
        val entry = { id: nextEntry, inMove: inMove }
        all {
          nextEntry <= ENTRIES,
          addEntry(leader, entry),
          given' = { entry: entry, term: copies.get(leader).term },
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
        all { copies.keys().contains(process), getWrites(process, leader, count) }
      },
      all {
        process == leader and copies.newestTerm(copies.keys()) <= NEW_LEADERS,
        startLeader(process),
      },
      all { canJoin, any {
        all { process == leader, askForChange(leader) },
        join(process, leader),
        leave(process, leader),
      } },
    }
  }
}

// The proofs. Each one goes through every case for its numbers. NEW_LEADERS is how many
// new leaders there are after the first one.

// 4 processes, 3 entries, and 3 new leaders.
module raft_four {
  import raft_promises(
    FIRST_ONES = 4, PROCESSES = 1.to(4), ENTRIES = 3, NEW_LEADERS = 3).*
}

// 5 processes, 2 entries, and 2 new leaders.
module raft_five {
  import raft_promises(
    FIRST_ONES = 5, PROCESSES = 1.to(5), ENTRIES = 2, NEW_LEADERS = 2).*
}

// 3 processes at first. Then they join and leave, so that there are 1 to 4. 2 entries,
// and 2 new leaders.
module raft_joins {
  import raft_promises(
    FIRST_ONES = 3, PROCESSES = 1.to(4), ENTRIES = 2, NEW_LEADERS = 2).*
}

// The same with 3 entries and 1 new leader. So a new leader can miss the change of the
// processes, and also entries before it.
module raft_joins_entries {
  import raft_promises(
    FIRST_ONES = 3, PROCESSES = 1.to(4), ENTRIES = 3, NEW_LEADERS = 1).*
}

// 4 processes at first, then 3 to 5, 1 entry, and 2 new leaders.
module raft_joins_five {
  import raft_promises(
    FIRST_ONES = 4, PROCESSES = 1.to(5), ENTRIES = 1, NEW_LEADERS = 2).*
}
