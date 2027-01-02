// JOINING PROMISES: no process is ever in two groups, and none waits forever.
//
// Proof for joining.qnt. This is also true if messages get lost. It also shows that the
// groups and processes there keep the contract in members.qnt.
//
// HOW THE COMPARISON WORKS
//
// The checker runs the real groups and processes beside the simple members, like a class
// and its mock in a test:
//
//   real      group invites    process accepts    group adds it    group removes it
//                                                      |                  |
//   simple              ( nothing changes )          join               leave
//
// A call is finished when the group has the entry in its log. All other steps finish no
// call, also if the group says no, or if the process hears that it is free. The proof
// makes the choice of the group, and gives it to the real code. So it knows before each
// step whether a call gets finished, and does not ask the real code for this.
//
// WHAT IT DOES NOT SHOW
//
// It does not show that any process ever joins or leaves. Groups that do nothing would
// pass too. noProcessWaitsForever only says that a process does not wait for an answer
// forever. The answer can always be no.
module joining_promises {
  import members.* from "./members"
  import joining.* from "./joining"

  // ===== 1. THE SIZES: each proof at the end sets them =====

  const GROUP_COUNT: int
  const PROCESS_COUNT: int

  // The checker needs an end to all that can go on forever. So these are limits.

  // The highest number of an invitation, and of an answer. The counters start at 1. So
  // each group makes one invitation less than this, and each process gives one answer
  // less.
  const MAX_INVITATIONS: int
  const MAX_LOST_MESSAGES: int

  // ===== 2. WHAT THE PROOF REMEMBERS =====

  var lostMessageCount: int

  // The simple members that run beside the real groups.
  var simpleMembers: Members

  // Whether the contract allowed the call that the last step has finished. If it has
  // finished none, this is true.
  var lastCallWasAllowed: bool

  // ===== 3. THE PROMISES =====

  def groupsWithMember(process: int): Set[int] =
    groups.keys().filter(id => groups.get(id).members.keys().contains(process))

  // Two groups never have a process in common. This is about the real groups. In
  // members.qnt, it is true by the type.
  val processIsInAtMostOneGroup =
    processes.keys().forall(process => groupsWithMember(process).size() <= 1)

  // A process that is in a group knows that it is not free. The group and the process
  // know the same answer number. So a process that hears that it is free is in no group.
  val membersKnowTheirGroup = processes.keys().forall(process => {
    val numberInProcess = processes.get(process).acceptedInvitation.answerNumber
    groupsWithMember(process).forall(id =>
      groups.get(id).members.get(process) == numberInProcess)
  })

  // BEFORE: a group adds or removes a process only if the contract allows it.
  val finishedCallsAreAllowed = lastCallWasAllowed

  // AFTER: each group has the members that the contract says.
  val looksLikeSimpleMembers = groups.keys().forall(id =>
    groups.get(id).members.keys() == membersOf(simpleMembers, id))

  val allPromisesHold = and {
    processIsInAtMostOneGroup,
    membersKnowTheirGroup,
    finishedCallsAreAllowed,
    looksLikeSimpleMembers,
  }

  // No process waits forever. Again and again, it is free or it is in a group. So it does
  // not wait forever for a group that has said no or has removed it.
  //
  // This takes as true that a message comes at some time if it is sent again and again.
  // strongFair says this: if messagesAreAnswered is possible again and again, it happens.
  temporal noProcessWaitsForever =
    strongFair(messagesAreAnswered, (groups, processes, sentMessages)) implies
      1.to(PROCESS_COUNT).forall(process => always(eventually(or {
        processes.get(process).acceptedInvitation == NO_ACCEPTED_INVITATION,
        groupsWithMember(process) != Set(),
      })))

  // ===== 4. THE STEPS THAT THE CHECKER TRIES =====

  // Process 1 is in group 1, process 2 is in group 2, and so on. If there are more
  // processes than groups, the others are free. If there are more groups, they are empty.
  action start = all {
    groups' = 1.to(GROUP_COUNT).mapBy(id => {
      members: if (id <= PROCESS_COUNT) Map(id -> 1) else Map(),
      openInvitation: 0,
      invitationCounter: 1,
    }),
    processes' = 1.to(PROCESS_COUNT).mapBy(id => {
      acceptedInvitation:
        if (id <= GROUP_COUNT) { group: id, invitationNumber: 1, answerNumber: 1 }
        else NO_ACCEPTED_INVITATION,
      answerCounter: 1,
    }),
    sentMessages' = Set(),
    lostMessageCount' = 0,
    simpleMembers' = 1.to(GROUP_COUNT).intersect(1.to(PROCESS_COUNT)).mapBy(id => id),
    lastCallWasAllowed' = true,
  }

  // What the simple members do in a step. Each step uses one of these three.

  action joinIsFinished(group: int, process: int): bool = all {
    simpleMembers' = membersAfterJoin(simpleMembers, group, process),
    lastCallWasAllowed' = canJoin(simpleMembers, process),
  }

  action leaveIsFinished(group: int, process: int): bool = all {
    simpleMembers' = membersAfterLeave(simpleMembers, group, process),
    lastCallWasAllowed' = canLeave(simpleMembers, group, process),
  }

  action noCallIsFinished = all {
    simpleMembers' = simpleMembers,
    lastCallWasAllowed' = true,
  }

  // Each step is one of these three.
  action step = any { messagesAreAnswered, somethingNewStarts, messageGetsLost }

  // A process sends its answer again, or a message arrives that is not an invitation.
  action messagesAreAnswered = all {
    lostMessageCount' = lostMessageCount,
    any {
      {
        nondet process = processes.keys().oneOf()
        all { processRepeatsAnswer(process), noCallIsFinished }
      },
      {
        nondet message = messagesWithoutInvitations.oneOf()
        nondet groupAgrees = Set(true, false).oneOf()
        all {
          receiveMessage(message, groupAgrees),
          match message {
            | AcceptInvitation(m) =>
                if (groupAgrees and groups.get(m.to).openInvitation == m.invitationNumber)
                  joinIsFinished(m.to, m.process)
                else noCallIsFinished
            | _ => noCallIsFinished
          },
        }
      },
    },
  }

  def messagesWithoutInvitations: Set[Message] = sentMessages.filter(m =>
    processes.keys().forall(process => not(isInvitationFor(m, process))))

  // A group invites or removes a process, or a process gets an invitation. Here are the
  // limits for the checker.
  action somethingNewStarts = {
    nondet id = groups.keys().oneOf()
    nondet process = processes.keys().oneOf()
    all {
      lostMessageCount' = lostMessageCount,
      any {
        all {
          groups.get(id).invitationCounter < MAX_INVITATIONS,
          groupInvitesProcess(id, process),
          noCallIsFinished,
        },
        all { groupRemovesProcess(id, process), leaveIsFinished(id, process) },
        {
          nondet invitation =
            sentMessages.filter(m => isInvitationFor(m, process)).oneOf()
          all {
            processes.get(process).answerCounter < MAX_INVITATIONS,
            receiveMessage(invitation, false),
            noCallIsFinished,
          }
        },
      },
    }
  }

  action messageGetsLost = {
    nondet message = sentMessages.oneOf()
    all {
      lostMessageCount < MAX_LOST_MESSAGES,
      lostMessageCount' = lostMessageCount + 1,
      networkLosesMessage(message),
      noCallIsFinished,
    }
  }

  pure def isInvitationFor(message: Message, process: int): bool =
    match message { | InviteProcess(m) => m.process == process | _ => false }
}

// ===== 5. THE PROOFS: each one goes through every case for its sizes =====

// 3 groups that want the same process, and 2 lost messages.
module joining_groups {
  import joining_promises(
    GROUP_COUNT = 3, PROCESS_COUNT = 1, MAX_INVITATIONS = 3, MAX_LOST_MESSAGES = 2).*
}

// 2 groups and 3 processes, and 2 lost messages.
module joining_processes {
  import joining_promises(
    GROUP_COUNT = 2, PROCESS_COUNT = 3, MAX_INVITATIONS = 2, MAX_LOST_MESSAGES = 2).*
}
