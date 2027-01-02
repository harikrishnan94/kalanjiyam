// RAFT: how the processes of one group keep the same log.
//
// Real model. raft_promises.qnt proves that it keeps the contract of the simple log in
// log.qnt. All other files use only that simple log.
//
// THE STORY
//
// A group has a few processes. Each one is a replica: it has its own copy of the log of
// the group. One process is the leader. Only the leader adds entries, and the others copy
// them. An entry is durable once a majority of the processes has it. If the leader fails,
// another process becomes the leader, and no durable entry gets lost.
//
//   process 1 (leader)    log: [A, B, C]     A and B are durable: at least 2 of 3
//   process 2             log: [A, B]        have them. C still waits.
//   process 3             log: [A]
//
// If process 2 becomes the leader now, C gets lost.
//
// The leader does not see the disks of the others. They must tell it what they have. So
// an entry is durable first, and the leader learns of it later. Then it makes the entry
// visible: from now on, it uses the entry in its answers.
//
// The members of the group can also change: a process can join or leave. Such a member
// change waits in the log of the leader too, like an entry.
//
// TAKEN AS TRUE, because Raft is known to do it. So there are no messages here, and a
// whole election is one step:
//
// - A term has at most one leader, and each new leader has a higher term.
// - A replica gets the entries of its leader in order, without gaps.
// - A new leader starts to work only when a majority has its whole log. In Raft, it first
//   adds an empty entry to find this out.
// - A leader that asks a majority finds out if there is a newer leader.
// - Only one process at a time joins or leaves.
// - A process that has left does not lead, unless it joins again.
//
// A process that is down or cut off takes no part in a step. It can take part again
// later, with the log that it had.
//
// ONLY IN THE MODEL
//
// All processes count with the new members at one moment: when a majority of the new
// group has the member change. In Raft, each process does this as soon as it has the
// change. That is why Raft needs the rule that only one process at a time joins or
// leaves. No proof here can show that it needs this rule.
module raft {
  import pezhai.* from "./pezhai"

  // ===== 1. WHAT THE DATA LOOKS LIKE =====

  // One entry of the log. What it writes makes no difference here. transaction.qnt has a
  // LogEntry too: the same entry, with its content.
  type LogEntry = {
    // A different number for each entry, so that a proof can tell them apart.
    writeId: int,
    // Whether, after this entry, a shard is on its way to or from this group.
    shardIsMoving: bool,
  }

  // What one process has on its disk.
  type Replica = {
    log: List[LogEntry],
    // The newest leader that this process has heard of, and the term of that leader.
    leader: Process,
    term: int,
  }
  type Replicas = Process -> Replica

  // ===== 2. THE STATE: everything that can change =====

  // One replica for each process that is in the group now.
  var replicas: Replicas

  // Where the member change waits: behind this many entries in the log of the leader.
  // NO_MEMBER_CHANGE if none waits.
  var memberChangePosition: int
  pure val NO_MEMBER_CHANGE = -1

  // How many entries the real leader has made visible. An old leader has such a number
  // too. The model leaves it out, because an old leader must ask a majority before it
  // answers, and then it learns that it no longer leads.
  var visibleCount: int

  // ===== 3. QUESTIONS ABOUT THE STATE: these change nothing =====

  // --- Majorities ---

  pure def isMajority(group: Replicas, processes: Set[Process]): bool =
    2 * processes.size() > group.keys().size()

  // All majorities that this process can be part of. With processes 1, 2, and 3, the ones
  // for process 1 are {1, 2}, {1, 3}, and {1, 2, 3}.
  def majoritiesWith(process: Process): Set[Set[Process]] = {
    val allSubsets = replicas.keys().powerset()
    allSubsets.filter(subset => subset.contains(process) and isMajority(replicas, subset))
  }

  // --- Who is the leader ---

  // An old leader believes this too, until it hears of a newer one.
  def believesItIsLeader(process: Process): bool =
    replicas.get(process).leader == process

  pure def highestTerm(group: Replicas, processes: Set[Process]): int = {
    val terms = processes.map(p => group.get(p).term)
    // Goes through all terms and keeps the highest one so far, starting with 0.
    terms.fold(0, (highest, term) => if (term > highest) term else highest)
  }

  // Which leader this majority knows: the one with the highest term. The set has only
  // this one process, because a term has at most one leader.
  def leaderKnownBy(majority: Set[Process]): Set[Process] = {
    val newest = majority.filter(p =>
      replicas.get(p).term == highestTerm(replicas, majority))
    newest.map(p => replicas.get(p).leader)
  }

  // What this process answers when someone asks it for the leader. If it believes that it
  // leads, it first asks a majority. The result is a set, because the answer can depend
  // on which majority it asks.
  def possibleLeaderAnswers(process: Process): Set[Process] =
    if (believesItIsLeader(process))
      majoritiesWith(process).map(majority => leaderKnownBy(majority)).flatten()
    else Set(replicas.get(process).leader)

  // The real leader: every majority that it asks confirms it.
  def isRealLeader(process: Process): bool =
    possibleLeaderAnswers(process) == Set(process)

  // Whether someone who asks this process for the leader always gets to the real one.
  // Only for a process in the group. This can be false: the process can name an older
  // leader, or one that has left the group. So a caller must also ask others.
  def leadsCallerToRealLeader(process: Process): bool =
    possibleLeaderAnswers(process).forall(answer =>
      replicas.keys().contains(answer) and isRealLeader(answer))

  // --- What is durable ---

  // Whether a majority has heard from this leader, and has this many of its entries.
  //
  // Only processes with the term of this leader count. They have copied its log from the
  // start, so the number of their entries is enough to know which ones they have. A
  // process with another term can have other entries.
  pure def majorityHasEntries(group: Replicas, leader: Process, count: int): bool = {
    val processesWithEntries = group.keys().filter(p => and {
      group.get(p).term == group.get(leader).term,
      group.get(p).log.length() >= count,
    })
    isMajority(group, processesWithEntries)
  }

  // How many entries of this leader are durable. This asks for each place in its log:
  // does a majority have the log up to here? Then the answer is also yes for all places
  // before it. So the number of these places is the number of durable entries.
  def durableCount(leader: Process): int = {
    val positions = replicas.get(leader).log.indices()
    positions.filter(i => majorityHasEntries(replicas, leader, i + 1)).size()
  }

  // --- Who can become the leader ---

  // Whether this voter accepts the candidate: the voter's log must not be newer. So a new
  // leader always has every durable entry.
  //
  // Raft compares the term of the last entry. Here the term of the process does the same,
  // because a process gets a new term only together with the log of that leader.
  def acceptsCandidate(voter: Process, candidate: Process): bool = {
    val voterTerm = replicas.get(voter).term
    val candidateTerm = replicas.get(candidate).term
    or {
      voterTerm < candidateTerm,
      voterTerm == candidateTerm and
        replicas.get(voter).log.length() <= replicas.get(candidate).log.length(),
    }
  }
  def majoritiesThatElect(candidate: Process): Set[Set[Process]] =
    majoritiesWith(candidate).filter(majority =>
      majority.forall(voter => acceptsCandidate(voter, candidate)))

  // --- Shard moves and member changes ---

  pure def isShardMovingAfter(log: List[LogEntry]): bool =
    log.length() > 0 and log[log.length() - 1].shardIsMoving

  // A new process first copies everything that the leader has. Only then it counts as a
  // member. So a member change never waits for it.
  pure def groupWithNewMember(
    group: Replicas, newProcess: Process, leader: Process
  ): Replicas = group.put(newProcess, group.get(leader))

  // ===== 4. WHAT CAN HAPPEN: each action is one step =====

  // WHO    a process that believes it is the leader
  // WHAT   adds one entry at the end of its own log
  // WHEN   the entry does not start a shard move while a member change waits
  // NOTE   A shard move and a member change never overlap. The leader checks this against
  //        its whole log, also against entries that wait. canChangeMembers in route.qnt
  //        says why. The model does not stop an old leader here, because it may not know
  //        of the member change. This does no harm, because its entry gets lost.
  action leaderAppendsEntry(leader: Process, entry: LogEntry): bool = {
    val replica = replicas.get(leader)
    val startsShardMove = entry.shardIsMoving and not(isShardMovingAfter(replica.log))
    val memberChangeWaits = memberChangePosition != NO_MEMBER_CHANGE
    all {
      believesItIsLeader(leader),
      not(startsShardMove and memberChangeWaits and isRealLeader(leader)),
      replicas' = replicas.set(leader, { ...replica, log: replica.log.append(entry) }),
      memberChangePosition' = memberChangePosition,
      visibleCount' = visibleCount,
    }
  }

  // WHO    any process. It copies from a process that believes it is the leader.
  // WHAT   takes the leader and term of that process, and the first entries of its log,
  //        up to this count, in place of its own
  // WHEN   the leader is newer than the one it knows, or it gets more entries than it has
  // NOTE   This is the step that makes an entry durable, if a majority has it now. Nobody
  //        needs to notice it.
  //        If the leader is newer, this log can get shorter. No durable entry gets lost:
  //        a newer leader has all of them, and the majority that has elected it has its
  //        whole log.
  action followerCopiesLog(follower: Process, leader: Process, count: int): bool = {
    val old = replicas.get(follower)
    val source = replicas.get(leader)
    val leaderIsNewer = old.term < source.term
    val getsMoreEntries = old.term == source.term and old.log.length() < count
    all {
      believesItIsLeader(leader),
      leaderIsNewer or getsMoreEntries,
      replicas' = replicas.set(follower,
        { ...source, log: source.log.slice(0, count) }),
      memberChangePosition' = memberChangePosition,
      visibleCount' = visibleCount,
    }
  }

  // WHO    the real leader
  // WHAT   makes the next entry visible
  // WHEN   a majority has told the leader that it has this entry. So the entry is
  //        durable.
  // NOTE   These messages can come late. So this step can happen at any time after the
  //        entry is durable. If the leader fails first, the next leader makes the entry
  //        visible.
  action nextEntryBecomesVisible(leader: Process): bool = all {
    isRealLeader(leader),
    visibleCount < durableCount(leader),
    replicas' = replicas,
    memberChangePosition' = memberChangePosition,
    visibleCount' = visibleCount + 1,
  }

  // WHO    any process, with a majority that accepts it
  // WHAT   becomes the leader, and this majority gets its whole log. Then all entries of
  //        this log are durable, and the new leader makes them visible.
  // NOTE   These can also be entries that were durable before, and the last leader has
  //        failed before it noticed that.
  //        A member change can wait in the log of the last leader. If the log of the new
  //        leader is too short to have this change, the change is lost. If not, the
  //        checker tries both: the change still waits, or it is lost. So the model allows
  //        more than a real group does.
  action processBecomesLeader(process: Process): bool = {
    nondet majority = majoritiesThatElect(process).oneOf()
    val old = replicas.get(process)
    // What the new leader and every other process of its majority have after this step.
    val newReplica = { ...old, leader: process, term: old.term + 1 }
    val canHaveMemberChange = memberChangePosition <= old.log.length()
    val possiblePositions =
      if (canHaveMemberChange) Set(memberChangePosition, NO_MEMBER_CHANGE)
      else Set(NO_MEMBER_CHANGE)
    nondet newPosition = possiblePositions.oneOf()
    all {
      replicas' = replicas.keys().mapBy(p =>
        if (majority.contains(p)) newReplica else replicas.get(p)),
      memberChangePosition' = newPosition,
      visibleCount' = old.log.length(),
    }
  }

  // A process joins or leaves in two steps. First the leader puts the member change into
  // its log. Then a majority has the change, and the process is a member, or no longer
  // one.

  // WHO    the real leader
  // WHAT   puts a member change at the end of its log, where it waits
  // WHEN   no shard is on its way to or from this group
  // NOTE   The model keeps only the place of the change, and not which process it is
  //        about. That is open until the change commits. If a change waits already, the
  //        new one takes its place here. A real leader must wait until the first one is
  //        over. An old leader can do this too, but its change never gets a majority. So
  //        the model leaves that out.
  action leaderProposesMemberChange(leader: Process): bool = all {
    isRealLeader(leader),
    not(isShardMovingAfter(replicas.get(leader).log)),
    replicas' = replicas,
    memberChangePosition' = replicas.get(leader).log.length(),
    visibleCount' = visibleCount,
  }

  // WHO    a process that is not in the group
  // WHAT   becomes a member, with a copy of the whole log of the leader
  // WHEN   the member change can commit, see memberChangeCommits
  action processJoins(process: Process, leader: Process): bool = all {
    not(replicas.keys().contains(process)),
    memberChangeCommits(leader, groupWithNewMember(replicas, process, leader)),
  }

  // WHO    a process that is in the group, but not the leader
  // WHAT   is no longer a member, and its replica no longer counts
  // WHEN   the member change can commit, see memberChangeCommits
  action processLeaves(process: Process, leader: Process): bool = {
    val remaining = replicas.keys().exclude(Set(process))
    all {
      replicas.keys().contains(process),
      memberChangeCommits(leader, remaining.mapBy(p => replicas.get(p))),
    }
  }

  // The part that both have in common.
  //
  // WHO    the real leader, which must also be in the new group
  // WHAT   the waiting member change commits, and the group has its new members
  // WHEN   a majority of the NEW group has all entries before the member change, and all
  //        entries that are durable already
  // NOTE   Entries behind the change can still wait. So clients that write all the time
  //        do not hold up the change.
  //        The change itself is not in the log of the model. So to have all entries
  //        before it stands for having the change.
  //        The leader may not know yet that an entry behind the change is durable. In
  //        Raft, the entries behind the change need a majority of the new group from the
  //        beginning. So a real leader need not check this.
  action memberChangeCommits(leader: Process, newGroup: Replicas): bool = all {
    memberChangePosition != NO_MEMBER_CHANGE,
    isRealLeader(leader),
    newGroup.keys().contains(leader),
    majorityHasEntries(newGroup, leader, memberChangePosition),
    majorityHasEntries(newGroup, leader, durableCount(leader)),
    replicas' = newGroup,
    memberChangePosition' = NO_MEMBER_CHANGE,
    visibleCount' = visibleCount,
  }
}
