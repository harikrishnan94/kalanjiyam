// RAFT PROMISES: the processes of raft.qnt act like the one log in log.qnt.
//
// Proof. The checker goes through every state that a small group can reach, and checks
// each promise in it. The sizes of the groups are at the end.
//
// HOW THE PROOF WORKS
//
// The checker runs the real group and the simple log side by side, like a class and its
// mock in a test. Both get the same calls. After each step, both must look the same from
// outside. For this, asSimpleLog shows the real group as if it had only one log:
//
//   real group     leader     process 2       leader makes     process 2 becomes
//                  adds B     copies B        B visible        the leader
//                    |                            |                |
//   simple log     append     B is durable    B is visible     a new leader comes
//
// An entry gets durable in the real group when enough processes have it. Nobody decides
// this, and nobody needs to notice it. So no step of raft.qnt says it. The simple log
// looks at the real group and follows, see simpleLogAfterDurable.
//
// WHAT IT DOES NOT SHOW
//
// It does not show that an entry ever gets durable or visible, or that a leader is ever
// elected. Only groupSurvivesLostProcesses says that an election is possible. Nothing
// here tells an old leader that its entry is lost. It finds out when it asks a majority.
//
// A comparison does not notice a contract that allows more than the real group does. For
// what matters most, contractLosesNothing looks at the contract alone.
module raft_promises {
  import pezhai.* from "./pezhai"
  import log.* from "./log"
  import raft.* from "./raft"

  // ===== 1. THE SIZES: each proof at the end sets them =====

  // The group starts with the processes 1 up to this number.
  const MEMBERS_AT_START: int
  // All processes that can ever be in the group.
  const ALL_PROCESSES: Set[Process]
  // The checker needs an end to these two. The first leader does not count.
  const MAX_ENTRIES: int
  const MAX_NEW_LEADERS: int

  // If there are more processes than members at the start, then processes join and leave.
  pure val MEMBERS_CAN_CHANGE = ALL_PROCESSES.size() > MEMBERS_AT_START

  // ===== 2. THE SIMPLE LOG THAT RUNS BESIDE THE REAL GROUP =====

  var simpleLog: Log[LogEntry]

  // One step before: the members, and the waiting member change. Only the promises about
  // member changes need them.
  var membersBefore: Set[Process]
  var memberChangePositionBefore: int

  // The number for the next entry. So all entries differ.
  var nextWriteId: int

  // ===== 3. WHAT THE GROUP LOOKS LIKE FROM OUTSIDE =====

  def realLeaders: Set[Process] = replicas.keys().filter(p => isRealLeader(p))

  // The one log that the group looks like: the log of its real leader.
  def asSimpleLog: Log[LogEntry] = {
    // Takes the only element of the set.
    val leader = realLeaders.fold(0, (_, p) => p)
    {
      entries: replicas.get(leader).log,
      durableCount: durableCount(leader),
      visibleCount: visibleCount,
      leaderTerm: replicas.get(leader).term,
    }
  }

  // The simple log, after the same entries got durable as in the real group. The variable
  // simpleLog does not have this yet for the last step, because a step cannot read the
  // state that it makes. If the contract does not allow it, then nothing changes here,
  // and looksLikeSimpleLog fails.
  def simpleLogAfterDurable: Log[LogEntry] =
    logAfterDurableUpTo(simpleLog, asSimpleLog.durableCount)

  // ===== 4. THE PROMISES =====

  // Others can believe that they lead. But they find out when they ask a majority.
  val exactlyOneRealLeader = realLeaders.size() == 1

  // Nobody can tell the real group from the simple log. This is also true after an old
  // leader has added an entry: both lose it.
  val looksLikeSimpleLog = asSimpleLog == simpleLogAfterDurable

  // READ: a majority confirms to a process that it is the leader exactly if the contract
  // allows this process to read. And then it gets the right entries from its own log.
  val leaderReadsVisibleEntries =
    replicas.keys().filter(p => believesItIsLeader(p)).forall(process => {
      val isConfirmed = possibleLeaderAnswers(process).contains(process)
      and {
        isConfirmed == canReadLog(simpleLogAfterDurable, replicas.get(process).term),
        isConfirmed implies and {
          visibleCount <= replicas.get(process).log.length(),
          replicas.get(process).log.slice(0, visibleCount) ==
            visibleEntries(simpleLogAfterDurable),
        },
      }
    })

  // No durable entry gets lost, or changes its place in the log. This is also true for
  // the entries that are not visible yet, so nobody may have noticed that they are
  // durable. The simple log has all entries that were durable before the last step.
  val durableEntriesNeverChange = and {
    simpleLog.durableCount <= asSimpleLog.durableCount,
    durableEntries(simpleLog) ==
      asSimpleLog.entries.slice(0, simpleLog.durableCount),
  }

  // An entry is visible only after it is durable, and then it stays visible.
  val visibleEntriesAreDurable = and {
    visibleCount <= asSimpleLog.durableCount,
    simpleLog.visibleCount <= visibleCount,
  }

  // The contract alone: whatever it allows next, all durable and all visible entries
  // stay, and only durable ones are visible.
  val contractLosesNothing = {
    def losesNothing(logAfter) = and {
      simpleLog.durableCount <= logAfter.durableCount,
      simpleLog.visibleCount <= logAfter.visibleCount,
      logAfter.visibleCount <= logAfter.durableCount,
      logAfter.durableCount <= logAfter.entries.length(),
      durableEntries(simpleLog) == logAfter.entries.slice(0, simpleLog.durableCount),
    }
    and {
      losesNothing(logAfterLeaderChange(simpleLog)),
      0.to(simpleLog.entries.length()).forall(count => and {
        losesNothing(logAfterDurableUpTo(simpleLog, count)),
        losesNothing(logAfterVisibleUpTo(simpleLog, count)),
      }),
    }
  }

  val membersHaveChanged = replicas.keys() != membersBefore

  // When a process joins or leaves, all entries before this member change are durable.
  // And one member change is for one process: after it, none waits.
  val memberChangeWaitsForEarlierEntries = membersHaveChanged implies and {
    memberChangePositionBefore <= asSimpleLog.durableCount,
    memberChangePosition == NO_MEMBER_CHANGE,
  }

  // When a process joins or leaves, no shard is on its way to or from the group. And no
  // entry that still waits starts such a move. route.qnt takes this as true.
  val membersStayDuringShardMove = membersHaveChanged implies
    asSimpleLog.durableCount.to(asSimpleLog.entries.length()).forall(count =>
      not(isShardMovingAfter(asSimpleLog.entries.slice(0, count))))

  // If less than half of the processes are lost for good, the others can still elect a
  // leader. processBecomesLeader then gives its whole log to a majority, so all of its
  // entries are durable and visible. It is enough to look at the largest losses.
  val groupSurvivesLostProcesses = {
    val memberCount = replicas.keys().size()
    def isLessThanHalf(count) = 2 * count < memberCount
    // With one more lost process, these would be half of the group or more.
    val largestLosses = replicas.keys().powerset().filter(lost =>
      isLessThanHalf(lost.size()) and not(isLessThanHalf(lost.size() + 1)))
    def othersCanElectALeader(lost) = replicas.keys().exists(candidate =>
      majoritiesThatElect(candidate).exists(majority =>
        majority.intersect(lost) == Set()))
    largestLosses.forall(lost => othersCanElectALeader(lost))
  }

  // A majority of the processes sends a caller to the real leader. So a caller that asks
  // at least half of the processes finds the leader. search.qnt takes this as true.
  val callerFindsTheLeader =
    isMajority(replicas, replicas.keys().filter(p => leadsCallerToRealLeader(p)))

  // If a majority of the group has some entries, then so does a majority of the group
  // with one new process. So a process that joins never holds up the member change.
  val newMemberHoldsNothingUp = realLeaders.forall(leader =>
    0.to(replicas.get(leader).log.length()).forall(count => {
      // Process 0 is in no group, so it stands for any new one.
      val newGroup = groupWithNewMember(replicas, 0, leader)
      majorityHasEntries(replicas, leader, count) implies
        majorityHasEntries(newGroup, leader, count)
    }))

  val allPromisesHold = and {
    exactlyOneRealLeader,
    durableEntriesNeverChange,
    visibleEntriesAreDurable,
    looksLikeSimpleLog,
    leaderReadsVisibleEntries,
    contractLosesNothing,
    memberChangeWaitsForEarlierEntries,
    membersStayDuringShardMove,
    groupSurvivesLostProcesses,
    callerFindsTheLeader,
    newMemberHoldsNothingUp,
  }

  // ===== 5. THE STEPS: the real group and the simple log side by side =====

  // Process 1 is the first leader, and all logs are empty.
  action start = all {
    replicas' = 1.to(MEMBERS_AT_START).mapBy(_ => { log: [], leader: 1, term: 1 }),
    memberChangePosition' = NO_MEMBER_CHANGE,
    visibleCount' = 0,
    simpleLog' = newLog([]),
    membersBefore' = 1.to(MEMBERS_AT_START),
    memberChangePositionBefore' = NO_MEMBER_CHANGE,
    nextWriteId' = 1,
  }

  action step = all {
    membersBefore' = replicas.keys(),
    memberChangePositionBefore' = memberChangePosition,
    any {
      aLeaderAppends,
      {
        // Any member. The actions below check whether it leads.
        nondet member = replicas.keys().oneOf()
        all {
          any {
            leaderMakesNextEntryVisible(member),
            aNewLeaderComes(member),
            all { anythingElse(member), simpleLog' = simpleLogAfterDurable },
          },
          nextWriteId' = nextWriteId,
        }
      },
    },
  }

  // The simple log gets the same entry, with the term of this leader. So if it is an old
  // leader, the simple log loses the entry.
  action aLeaderAppends = {
    nondet leader = replicas.keys().oneOf()
    // Shard moves make a difference only if the members can change.
    nondet shardIsMoving =
      (if (MEMBERS_CAN_CHANGE) Set(true, false) else Set(false)).oneOf()
    val entry = { writeId: nextWriteId, shardIsMoving: shardIsMoving }
    all {
      nextWriteId <= MAX_ENTRIES,
      leaderAppendsEntry(leader, entry),
      simpleLog' =
        logAfterAppend(simpleLogAfterDurable, replicas.get(leader).term, entry),
      nextWriteId' = nextWriteId + 1,
    }
  }

  action leaderMakesNextEntryVisible(leader: Process): bool = all {
    nextEntryBecomesVisible(leader),
    simpleLog' =
      logAfterVisibleUpTo(simpleLogAfterDurable, simpleLogAfterDurable.visibleCount + 1),
  }

  // The new leader keeps its whole log, also entries that were not durable. In the simple
  // log, these get durable first. Then the new leader comes, and makes them all visible.
  action aNewLeaderComes(process: Process): bool = {
    val keptCount = replicas.get(process).log.length()
    val keptEntriesAreDurable = logAfterDurableUpTo(simpleLogAfterDurable, keptCount)
    all {
      highestTerm(replicas, replicas.keys()) <= MAX_NEW_LEADERS,
      processBecomesLeader(process),
      simpleLog' =
        logAfterVisibleUpTo(logAfterLeaderChange(keptEntriesAreDurable), keptCount),
    }
  }

  // In all these steps, entries can get durable, and nothing else changes in the simple
  // log. This can also happen when a process leaves: then fewer processes are a majority.
  action anythingElse(member: Process): bool = any {
    {
      nondet follower = replicas.keys().oneOf()
      nondet count = 0.to(replicas.get(member).log.length()).oneOf()
      followerCopiesLog(follower, member, count)
    },
    all { MEMBERS_CAN_CHANGE, membersChange(member) },
  }

  action membersChange(leader: Process): bool = any {
    leaderProposesMemberChange(leader),
    {
      nondet process = ALL_PROCESSES.oneOf()
      any { processJoins(process, leader), processLeaves(process, leader) }
    },
  }
}

// ===== 6. THE PROOFS: each one goes through every case for its sizes =====

// 4 processes, 3 entries, and 3 new leaders.
module raft_four {
  import raft_promises(
    MEMBERS_AT_START = 4, ALL_PROCESSES = 1.to(4),
    MAX_ENTRIES = 3, MAX_NEW_LEADERS = 3).*
}

// 5 processes, 2 entries, and 2 new leaders.
module raft_five {
  import raft_promises(
    MEMBERS_AT_START = 5, ALL_PROCESSES = 1.to(5),
    MAX_ENTRIES = 2, MAX_NEW_LEADERS = 2).*
}

// 3 processes at first. Then they join and leave, so that there are 1 to 4. 2 entries,
// and 2 new leaders.
module raft_joins {
  import raft_promises(
    MEMBERS_AT_START = 3, ALL_PROCESSES = 1.to(4),
    MAX_ENTRIES = 2, MAX_NEW_LEADERS = 2).*
}

// The same with 3 entries and 1 new leader. So a new leader can miss the waiting member
// change, and also entries before it.
module raft_joins_entries {
  import raft_promises(
    MEMBERS_AT_START = 3, ALL_PROCESSES = 1.to(4),
    MAX_ENTRIES = 3, MAX_NEW_LEADERS = 1).*
}

// 4 processes at first. Then they join and leave, so that there are 1 to 5. 1 entry, and
// 2 new leaders.
module raft_joins_five {
  import raft_promises(
    MEMBERS_AT_START = 4, ALL_PROCESSES = 1.to(5),
    MAX_ENTRIES = 1, MAX_NEW_LEADERS = 2).*
}
