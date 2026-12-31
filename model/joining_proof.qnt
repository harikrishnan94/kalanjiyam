// Proof for joining.qnt: no process is ever in two groups. The sizes are at the end.
module joining_promises {
  import joining.* from "./joining"

  const GROUPS: int
  const PROCESSES: int
  // The checker needs an end to this: how many offers each group makes, and how many
  // agreements each process.
  const COUNT: int
  // How many messages get lost.
  const LOSSES: int

  var lost: int

  def groupsWith(process: int): Set[int] =
    groups.keys().filter(g => groups.get(g).members.keys().contains(process))
  val oneGroup = processes.keys().forall(p => groupsWith(p).size() <= 1)
  // A process that is in a group knows that it is not free. The group knows its
  // agreement.
  val membersKnow = processes.keys().forall(p => groupsWith(p).forall(g =>
    groups.get(g).members.get(p) == processes.get(p).agreed.agreement))
  val safe = oneGroup and membersKnow

  // Every process is free at some time, or it is in a group. So it does not wait forever
  // for a group that has said no or has removed it.
  temporal nobodyWaits = strongFair(answers, (groups, processes, messages)) implies
    1.to(PROCESSES).forall(p => always(eventually(
      processes.get(p).agreed == NOTHING_AGREED or groupsWith(p) != Set())))

  // Each group has one process, and any others are free.
  action start = all {
    groups' = 1.to(GROUPS).mapBy(g => {
      members: if (g <= PROCESSES) Map(g -> 1) else Map(), offer: 0, count: 1 }),
    processes' = 1.to(PROCESSES).mapBy(p => { count: 1, agreed:
      if (p <= GROUPS) { to: p, offer: 1, agreement: 1 } else NOTHING_AGREED }),
    messages' = Set(),
    lost' = 0,
  }
  action step = any {
    answers,
    {
      nondet group = groups.keys().oneOf()
      nondet process = processes.keys().oneOf()
      all {
        lost' = lost,
        any {
          all { groups.get(group).count < COUNT, invites(group, process) },
          removes(group, process),
          {
            nondet message = messages.filter(m => isInvitationFor(m, process)).oneOf()
            all { processes.get(process).count < COUNT, gets(message) }
          },
        },
      }
    },
    {
      nondet message = messages.oneOf()
      all { lost < LOSSES, lost' = lost + 1, loses(message) }
    },
  }
  action answers = all {
    lost' = lost,
    any {
      {
        nondet process = processes.keys().oneOf()
        asksAgain(process)
      },
      {
        nondet message = messages.filter(m =>
          processes.keys().forall(p => not(isInvitationFor(m, p)))).oneOf()
        gets(message)
      },
    },
  }
  pure def isInvitationFor(message: Message, id: int): bool =
    match message { | Invites(m) => m.process == id | _ => false }
}

// The proofs. Each one goes through every case for its numbers.

// 3 groups that want the same process, and 2 lost messages.
module joining_groups {
  import joining_promises(GROUPS = 3, PROCESSES = 1, COUNT = 3, LOSSES = 2).*
}

// 2 groups and 3 processes, and 2 lost messages.
module joining_processes {
  import joining_promises(GROUPS = 2, PROCESSES = 3, COUNT = 2, LOSSES = 2).*
}
