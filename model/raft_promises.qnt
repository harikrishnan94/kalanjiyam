// RAFT PROMISES: the processes of raft.qnt act like the one log in log.qnt.
//
// Proof. The checker goes through every state that a small group can reach, and checks
// each promise in it. The sizes of the groups are at the end.
//
// HOW THE PROOF WORKS
//
// The proof looks at the real group from outside, as if it had only one log. That is
// asSimpleLog. It also remembers how this log looked one step before. Then each step of
// the processes must be an allowed step of the simple log.
//
//   before the step    asSimpleLog was [A, B], 1 committed       <- stateBefore
//   the step           process 2 copies B from the leader
//   after the step     asSimpleLog is [A, B], 2 committed        <- allowed: B commits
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

  // ===== 2. WHAT THE PROOF REMEMBERS =====

  // One step before: the simple log, the members, and the waiting member change.
  var stateBefore: Log[LogEntry]
  var membersBefore: Set[Process]
  var memberChangePositionBefore: int

  // The entry that a leader added in the last step, and the term of this leader.
  // NO_APPEND if the last step was another one.
  var lastAppend: { entry: LogEntry, term: int }
  pure val NO_APPEND = { entry: { writeId: 0, shardIsMoving: false }, term: 0 }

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
      committedCount: committedCount(leader),
      leaderTerm: replicas.get(leader).term,
    }
  }

  // ===== 4. THE PROMISES =====

  // Others can believe that they lead. But they find out when they ask a majority. So a
  // leader that has asked a majority can answer from its committed entries.
  val exactlyOneRealLeader = realLeaders.size() == 1

  // No committed entry gets lost, or changes its place in the log.
  val committedEntriesNeverChange = and {
    stateBefore.committedCount <= asSimpleLog.committedCount,
    committedEntries(stateBefore) ==
      asSimpleLog.entries.slice(0, stateBefore.committedCount),
  }

  // Each step of the processes is a step of the simple log. A group with one process adds
  // an entry and commits it in the same step. So the append comes first, and then the
  // other steps.
  val everyStepIsALogStep = {
    val afterAppend = if (lastAppend == NO_APPEND) stateBefore
      else logAfterAppend(stateBefore, lastAppend.term, lastAppend.entry)
    isAllowedLogStep(afterAppend, asSimpleLog)
  }

  // isAllowedLogStep in log.qnt gives the right answer. It says yes to a commit, and to a
  // commit with a new leader after it, exactly if canCommitUpTo allows this count. And it
  // says no to an append. transaction.qnt relies on these steps.
  val logStepCheckIsExact = and {
    // An append: the check cannot know whether a leader really got this entry.
    not(isAllowedLogStep(asSimpleLog,
      logAfterAppend(asSimpleLog, asSimpleLog.leaderTerm, NO_APPEND.entry))),
    0.to(asSimpleLog.entries.length()).forall(count => {
      val afterCommit = logAfterCommit(asSimpleLog, count)
      val afterBoth = logAfterLeaderChange(afterCommit)
      val isAllowed = canCommitUpTo(asSimpleLog, count)
      and {
        isAllowedLogStep(asSimpleLog, afterCommit) == isAllowed,
        isAllowedLogStep(asSimpleLog, afterBoth) == isAllowed,
      }
    }),
  }

  val membersHaveChanged = replicas.keys() != membersBefore

  // When a process joins or leaves, all entries before this member change are committed.
  val memberChangeWaitsForEarlierEntries =
    membersHaveChanged implies memberChangePositionBefore <= asSimpleLog.committedCount

  // When a process joins or leaves, no shard is on its way to or from the group. And no
  // entry that still waits starts such a move. route.qnt takes this as true.
  val membersStayDuringShardMove = membersHaveChanged implies
    asSimpleLog.committedCount.to(asSimpleLog.entries.length()).forall(count =>
      not(isShardMovingAfter(asSimpleLog.entries.slice(0, count))))

  // If less than half of the processes are lost for good, the others can still elect a
  // leader. processBecomesLeader then gives its whole log to a majority, so all of its
  // entries are committed. It is enough to look at the largest losses.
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
    committedEntriesNeverChange,
    everyStepIsALogStep,
    logStepCheckIsExact,
    memberChangeWaitsForEarlierEntries,
    membersStayDuringShardMove,
    groupSurvivesLostProcesses,
    callerFindsTheLeader,
    newMemberHoldsNothingUp,
  }

  // ===== 5. THE STEPS THAT THE CHECKER TRIES =====

  // Process 1 is the first leader, and all logs are empty.
  action start = all {
    replicas' = 1.to(MEMBERS_AT_START).mapBy(_ => { log: [], leader: 1, term: 1 }),
    memberChangePosition' = NO_MEMBER_CHANGE,
    stateBefore' = newLog([]),
    membersBefore' = 1.to(MEMBERS_AT_START),
    memberChangePositionBefore' = NO_MEMBER_CHANGE,
    lastAppend' = NO_APPEND,
    nextWriteId' = 1,
  }

  // One step: a leader adds an entry, or something else happens in the group.
  action step = all {
    stateBefore' = asSimpleLog,
    membersBefore' = replicas.keys(),
    memberChangePositionBefore' = memberChangePosition,
    any {
      aLeaderAppends,
      all { anythingElse, lastAppend' = NO_APPEND, nextWriteId' = nextWriteId },
    },
  }

  action aLeaderAppends = {
    nondet leader = replicas.keys().oneOf()
    // Shard moves make a difference only if the members can change.
    nondet shardIsMoving =
      (if (MEMBERS_CAN_CHANGE) Set(true, false) else Set(false)).oneOf()
    val entry = { writeId: nextWriteId, shardIsMoving: shardIsMoving }
    all {
      nextWriteId <= MAX_ENTRIES,
      leaderAppendsEntry(leader, entry),
      lastAppend' = { entry: entry, term: replicas.get(leader).term },
      nextWriteId' = nextWriteId + 1,
    }
  }

  action anythingElse = {
    // Any member. The actions below check whether it leads.
    nondet member = replicas.keys().oneOf()
    any {
      {
        nondet follower = replicas.keys().oneOf()
        nondet count = 0.to(replicas.get(member).log.length()).oneOf()
        followerCopiesLog(follower, member, count)
      },
      all {
        highestTerm(replicas, replicas.keys()) <= MAX_NEW_LEADERS,
        processBecomesLeader(member),
      },
      all { MEMBERS_CAN_CHANGE, membersChange(member) },
    }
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
