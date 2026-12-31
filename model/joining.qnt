// Real model: groups send messages to let a process join. joining_proof.qnt proves that
// no process is ever in two groups. finding.qnt takes this as true.
//
// Messages can get lost, come late, or come many times, as in messages.qnt. It goes like
// this, and it is the same idea as the start of a move there:
//
//   group                process
//   Invites  -------->               The group can still say no.
//            <--------  Agrees       From now on, the process refuses all other groups.
//   The process is in the group now. The group removes it at some time, or never.
//   Frees    -------->               The process can agree again. The group also sends
//                                    this if it says no.
//
// The one that waits is the process. It repeats Agrees until it is free, and the group
// answers every time. So a process can be down when its group removes it. While it is in
// the group, it gets no answer.
//
// Each step of a group is one entry in its list. So the group tells others only what a
// majority has. When it adds or removes the process, copies.qnt says how. finding.qnt
// says when: never during a move, and never the last process.
//
// Taken as true here: a message for a group finds it at some time, as in messages.qnt.
//
// Only in the model: a group can look empty, because the processes that never move are
// not here.
module joining {
  type Message =
      Invites({ from: int, process: int, offer: int })
    | Agrees({ process: int, to: int, offer: int, agreement: int })
    // The process is not in the group for this agreement, and never will be again.
    | Frees({ process: int, agreement: int })

  type Group = {
    // The processes in the group, each with its agreement.
    members: int -> int,
    // The offer that still holds, or 0, and how many offers it has made.
    offer: int,
    count: int,
  }
  type Member = {
    // Its agreement that still holds. If there is none, NOTHING_AGREED.
    agreed: { to: int, offer: int, agreement: int },
    // How many agreements it has made.
    count: int,
  }
  pure val NOTHING_AGREED = { to: 0, offer: 0, agreement: 0 }

  var groups: int -> Group
  var processes: int -> Member
  // Every message that was sent, and did not get lost.
  var messages: Set[Message]

  action groupDoes(id: int, new: Group, sent: Set[Message]): bool = all {
    groups' = groups.set(id, new),
    processes' = processes,
    messages' = messages.union(sent),
  }
  // Then the process sends what follows from its new state.
  action processDoes(id: int, new: Member): bool = all {
    groups' = groups,
    processes' = processes.set(id, new),
    messages' = messages.union(
      if (new.agreed == NOTHING_AGREED) Set() else Set(Agrees({ process: id,
        to: new.agreed.to, offer: new.agreed.offer, agreement: new.agreed.agreement }))),
  }

  // Its last offer no longer holds then.
  action invites(id: int, process: int): bool = {
    val group = groups.get(id)
    val offer = group.count + 1
    all {
      not(group.members.keys().contains(process)),
      groupDoes(id, { ...group, offer: offer, count: offer },
        Set(Invites({ from: id, process: process, offer: offer }))),
    }
  }
  action removes(id: int, process: int): bool = {
    val group = groups.get(id)
    val left = group.members.keys().exclude(Set(process))
    all {
      group.members.keys().contains(process),
      groupDoes(id, { ...group, members: left.mapBy(p => group.members.get(p)) },
        Set(Frees({ process: process, agreement: group.members.get(process) }))),
    }
  }

  action asksAgain(process: int): bool = processDoes(process, processes.get(process))

  // What the receiver of a message does. Each message can come at any time, and again.
  action gets(message: Message): bool = match message {
    | Invites(m) => {
        val process = processes.get(m.process)
        val agreement = process.count + 1
        all {
          process.agreed == NOTHING_AGREED,
          processDoes(m.process, { count: agreement,
            agreed: { to: m.from, offer: m.offer, agreement: agreement } }),
        }
      }
    | Agrees(m) => {
        val group = groups.get(m.to)
        val holds = group.offer == m.offer
        val isIn = group.members.keys().contains(m.process) and
          group.members.get(m.process) == m.agreement
        val refusal = Set(Frees({ process: m.process, agreement: m.agreement }))
        any {
          all { holds, groupDoes(m.to, { ...group,
            offer: 0, members: group.members.put(m.process, m.agreement) }, Set()) },
          // From now on, the offer no longer holds. So the group cannot add it later.
          all { holds, groupDoes(m.to, { ...group, offer: 0 }, refusal) },
          all { not(holds) and not(isIn), groupDoes(m.to, group, refusal) },
        }
      }
    | Frees(m) => {
        val process = processes.get(m.process)
        all {
          process.agreed.agreement == m.agreement,
          processDoes(m.process, { ...process, agreed: NOTHING_AGREED }),
        }
      }
  }
  // Nobody gets it, unless someone sends it again.
  action loses(message: Message): bool = all {
    messages.contains(message),
    messages' = messages.exclude(Set(message)),
    groups' = groups,
    processes' = processes,
  }
}
