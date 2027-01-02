// JOINING: how a process joins a group, and never two groups.
//
// Real model. members.qnt is the contract with its callers, such as route.qnt.
// joining_promises.qnt proves that the groups and processes here keep it, and that no
// process is ever in two groups.
//
// THE STORY
//
// Groups and processes can only send messages. Each message can get lost, come late, or
// come many times, as in messages.qnt. A process joins like this. It is the same idea as
// the start of a shard move there:
//
//   group                          process
//   InviteProcess    -------->                       The group can still say no.
//                    <--------  AcceptInvitation     From now on, the process ignores all
//                                                    other groups.
//
//   Now the group adds the process. It removes the process at some time, or never.
//
//   ReleaseProcess   -------->                       The process is free, and can join
//                                                    another group. The group also sends
//                                                    this if it says no.
//
// The one that waits is the process, and not the group. It sends AcceptInvitation again
// and again until it is free, also while it is in the group. While it is in the group, it
// gets no answer. In all other cases, the group adds it, or answers with ReleaseProcess.
// So a process can be down when its group removes it. It asks again later, and then
// learns that it is free.
//
// Each step of a group is one entry in its log. So the group tells others only what a
// majority has. raft.qnt says how a group adds or removes a process. route.qnt says when:
// never during a move of a shard, and never the last process.
//
// TAKEN AS TRUE
//
// A message for a group finds it at some time, as in messages.qnt.
//
// ONLY IN THE MODEL
//
// A group can look empty, because the processes that never join or leave are not here.
module joining {

  // ===== 1. WHAT THE DATA LOOKS LIKE =====

  // Groups and processes are numbers here.

  type Message =
      // Group: do you want to join?
      InviteProcess({ from: int, process: int, invitationNumber: int })
      // Process: yes, and I ignore all other groups.
    | AcceptInvitation(
        { process: int, to: int, invitationNumber: int, answerNumber: int })
      // Group: this answer no longer counts. It will not bring you into this group later.
    | ReleaseProcess({ process: int, answerNumber: int })

  // What one group knows.
  type Group = {
    // The processes in the group, each with the number of the answer that brought it in.
    members: int -> int,
    // The number of its invitation that still holds, or 0. It has at most one.
    openInvitation: int,
    // Gives each invitation of this group its own number.
    invitationCounter: int,
  }

  // What one process knows.
  type ProcessState = {
    // The invitation that it has accepted, until the group releases it. If there is none,
    // NO_ACCEPTED_INVITATION.
    acceptedInvitation: { group: int, invitationNumber: int, answerNumber: int },
    // Gives each answer of this process its own number.
    answerCounter: int,
  }
  pure val NO_ACCEPTED_INVITATION = { group: 0, invitationNumber: 0, answerNumber: 0 }

  // ===== 2. THE STATE: everything that can change =====

  var groups: int -> Group
  var processes: int -> ProcessState

  // Every message that was sent, and did not get lost. A message stays here after someone
  // has received it. So it can come again.
  var sentMessages: Set[Message]

  // ===== 3. QUESTIONS ABOUT THE STATE: these change nothing =====

  // What a process in this state sends, again and again until the group releases it.
  pure def answerToRepeat(id: int, process: ProcessState): Set[Message] = {
    val accepted = process.acceptedInvitation
    if (accepted == NO_ACCEPTED_INVITATION) Set()
    else Set(AcceptInvitation({ process: id, to: accepted.group,
      invitationNumber: accepted.invitationNumber, answerNumber: accepted.answerNumber }))
  }

  // ===== 4. WHAT EACH ONE DOES BY ITSELF: each action is one step =====

  // WHO    any group. All actions of a group below use this one.
  // WHAT   gets a new state, and sends these messages
  action groupActs(id: int, newState: Group, newMessages: Set[Message]): bool = all {
    groups' = groups.set(id, newState),
    processes' = processes,
    sentMessages' = sentMessages.union(newMessages),
  }

  // WHO    any process. All actions of a process below use this one.
  // WHAT   gets a new state, and sends what follows from it
  action processActs(id: int, newState: ProcessState): bool = all {
    groups' = groups,
    processes' = processes.set(id, newState),
    sentMessages' = sentMessages.union(answerToRepeat(id, newState)),
  }

  // WHO    any group
  // WHAT   invites a process. Its last invitation no longer holds then.
  // WHEN   the process is not in this group
  action groupInvitesProcess(id: int, process: int): bool = {
    val group = groups.get(id)
    val invitationNumber = group.invitationCounter + 1
    val withInvitation = { ...group, openInvitation: invitationNumber,
      invitationCounter: invitationNumber }
    all {
      // This only saves messages. A process in this group would ignore the invitation.
      not(group.members.keys().contains(process)),
      groupActs(id, withInvitation, Set(InviteProcess(
        { from: id, process: process, invitationNumber: invitationNumber }))),
    }
  }

  // WHO    any group
  // WHAT   removes one of its processes, and tells it that it is free
  // WHEN   always. route.qnt says when a real group does this.
  // NOTE   ReleaseProcess only saves time here. If it gets lost, the process sends its
  //        answer again, and then the group says it again.
  action groupRemovesProcess(id: int, process: int): bool = {
    val group = groups.get(id)
    val remaining = group.members.keys().exclude(Set(process))
    val withoutProcess = { ...group, members: remaining.mapBy(p => group.members.get(p)) }
    all {
      group.members.keys().contains(process),
      groupActs(id, withoutProcess, Set(ReleaseProcess(
        { process: process, answerNumber: group.members.get(process) }))),
    }
  }

  // WHO    any process
  // WHAT   sends its answer again, because a message can get lost
  // WHEN   always. If the process is free, nothing changes.
  action processRepeatsAnswer(id: int): bool = processActs(id, processes.get(id))

  // ===== 5. WHAT EACH ONE DOES WITH A MESSAGE: each action is one step =====

  // A message can come at any time, and more than once. So each action first checks
  // whether the message is still of use.

  // WHO    a process gets InviteProcess
  // WHAT   accepts the invitation. It sends AcceptInvitation until it is free.
  // WHEN   it is free
  action processReceivesInvitation(
    message: { from: int, process: int, invitationNumber: int }
  ): bool = {
    val process = processes.get(message.process)
    val isFree = process.acceptedInvitation == NO_ACCEPTED_INVITATION
    val answerNumber = process.answerCounter + 1
    val accepted = { group: message.from, invitationNumber: message.invitationNumber,
      answerNumber: answerNumber }
    all {
      isFree,
      processActs(message.process,
        { acceptedInvitation: accepted, answerCounter: answerNumber }),
    }
  }

  // WHO    a group gets AcceptInvitation
  // WHAT   adds the process if it agrees. If not, it says no and releases the process.
  // WHEN   always. But if the process is in the group for this answer, no step happens:
  //        the group has nothing to say.
  // NOTE   groupAgrees is the choice of the group. Its reasons are not here.
  action groupReceivesAcceptance(
    message: { process: int, to: int, invitationNumber: int, answerNumber: int },
    groupAgrees: bool
  ): bool = {
    val group = groups.get(message.to)
    val invitationStillHolds = group.openInvitation == message.invitationNumber
    val isMember = group.members.keys().contains(message.process) and
      group.members.get(message.process) == message.answerNumber
    val withProcess = { ...group, openInvitation: 0,
      members: group.members.put(message.process, message.answerNumber) }
    val release =
      ReleaseProcess({ process: message.process, answerNumber: message.answerNumber })
    any {
      // Adds the process.
      all {
        invitationStillHolds,
        groupAgrees,
        groupActs(message.to, withProcess, Set()),
      },
      // Says no. From now on, the invitation no longer holds. So the group cannot add
      // the process for this answer later.
      all {
        invitationStillHolds,
        not(groupAgrees),
        groupActs(message.to, { ...group, openInvitation: 0 }, Set(release)),
      },
      // Says again that the process is free, because a message can get lost.
      all {
        not(invitationStillHolds) and not(isMember),
        groupActs(message.to, group, Set(release)),
      },
    }
  }

  // WHO    a process gets ReleaseProcess
  // WHAT   is free, and can accept another invitation
  // WHEN   the message is about its present answer
  action processReceivesRelease(message: { process: int, answerNumber: int }): bool = {
    val process = processes.get(message.process)
    val isForThisAnswer = process.acceptedInvitation.answerNumber == message.answerNumber
    all {
      isForThisAnswer,
      processActs(message.process,
        { ...process, acceptedInvitation: NO_ACCEPTED_INVITATION }),
    }
  }

  // ===== 6. THE NETWORK =====

  // A message arrives. Here m is what is in the message. Only a group that gets
  // AcceptInvitation has a choice. For all other messages, groupAgrees does not count.
  action receiveMessage(message: Message, groupAgrees: bool): bool = match message {
    | InviteProcess(m) => processReceivesInvitation(m)
    | AcceptInvitation(m) => groupReceivesAcceptance(m, groupAgrees)
    | ReleaseProcess(m) => processReceivesRelease(m)
  }

  // A message gets lost. Nobody receives it, unless someone sends it again.
  action networkLosesMessage(message: Message): bool = all {
    sentMessages.contains(message),
    sentMessages' = sentMessages.exclude(Set(message)),
    groups' = groups,
    processes' = processes,
  }
}
