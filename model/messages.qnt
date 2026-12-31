// Real model: groups send messages to move a shard. They act like moves.qnt.
// messages_proof.qnt has the proof.
//
// No group sees another one. It only gets messages, and each one can get lost, come late,
// or come many times. A move goes like this:
//
//   old group          new group
//   Offers  -------->              The old one can still say no.
//           <--------  Agrees      From now on, the new one keeps its processes.
//   Leaves  -------->              The old one has stopped to serve the shard. The new
//                                  one copies it, and starts to serve it.
//           <--------  IsRight     All ROUTE entries name the new one.
//   LetsGo  -------->              The old one no longer keeps the shard.
//
// Lost messages do no harm, because the one that waits asks again. This is always the new
// group. What it asks follows from its state, so it can repeat it at any time, also after
// a new leader. The other side answers every time, also if it has done its part long ago.
//
// Old messages do no harm, because everything that can change has a number that only goes
// up: the shard with each move, and the processes of a group with each change. Each group
// also counts its offers and its agreements.
//
// Each step here is one step of one group: transactions.qnt and copies.qnt show that a
// group can do this. So before the leader tells another group anything, it asks a
// majority if it still leads, and it tells only what is committed.
//
// When a group answers a caller, it can use only what it knows itself. If it has agreed
// to get the shard, but does not know yet if the old group has left it, then it first
// asks again with Agrees. The answer says whether the caller must wait.
//
// The model has one shard. With more of them, a group has one version, and all the rest
// for each shard. Offers and Agrees then also say the shard. A split gives the number of
// the shard to both parts, and a merge gives the higher one. If a level goes away, the
// shard above gets a higher number than both had. A shard on a new level gets a higher
// number than the shard above it. All of these end the offer. Then this file is true for
// each key on each level: getsNumber is all that it sees of these changes.
//
// Taken as true here:
//
// - A message for a group finds it at some time, also if the group has changed its
//   processes. So a process that has left must be able to say who is in the group now.
// - The content and the entries of a shard stay as they are from Leaves on. So it makes
//   no difference when the new group copies them. transactions_proof.qnt and
//   cluster_proof.qnt show this for the content.
// - The group that has an entry can change too, because the shard above can move. It
//   takes its entries along. A group that no longer serves the shard above does not
//   answer Names, and the next one does.
module messages {
  type Message =
      Offers({ from: int, to: int, offer: int })
    | Agrees({ from: int, to: int, offer: int, agreement: int })
    // The number that the shard has in the old group.
    | Leaves({ from: int, to: int, agreement: int, number: int })
    // The answer to Agrees if the old group has not left the shard for this agreement.
    // It never will.
    | Refuses({ to: int, agreement: int })
    // A group asks for its present processes in the entries of the shard. The version
    // says which processes these are.
    | Names({ from: int, number: int, version: int })
    // The answer: the entry of this key has them.
    | IsNamed({ to: int, key: int, number: int, version: int })
    | IsRight({ from: int, to: int, number: int })
    | LetsGo({ to: int, number: int })

  type Group = {
    version: int,
    // The number of the shard, or 0 if the group does not have it.
    number: int,
    // The new group and its agreement, if this group has left the shard. If not, NOBODY.
    left: { to: int, agreement: int },
    // The last group, or 0 once this one knows that the last one has let the shard go.
    last: int,
    // The keys whose entries name its present processes, as far as it knows.
    named: Set[int],
    // Its offer that still holds, or 0. It has at most one.
    offer: int,
    // Its agreement, until it gets the answer. If there is none, NOTHING_AGREED.
    agreed: { to: int, offer: int, agreement: int },
    // How many offers and agreements it has made.
    count: int,
  }
  pure val NOBODY = { to: 0, agreement: 0 }
  pure val NOTHING_AGREED = { to: 0, offer: 0, agreement: 0 }

  var groups: int -> Group
  // The ROUTE entry of each key of the shard: the version of the processes of a group.
  var entries: int -> { from: int, number: int, version: int }
  // Every message that was sent, and did not get lost. It stays here after someone gets
  // it, so it can come again.
  var messages: Set[Message]

  pure def servesIt(group: Group): bool = group.number != 0 and group.left == NOBODY
  def isNamed(group: Group): bool = group.named == entries.keys()
  // The last move is over, and all entries name its present processes.
  def isSettled(group: Group): bool =
    group.servesIt() and group.last == 0 and group.isNamed()

  // What a group in this state asks for, again and again until it gets the answer.
  def asked(group: Group, id: int): Set[Message] = {
    val agreed = group.agreed
    if (agreed != NOTHING_AGREED) Set(Agrees(
      { from: id, to: agreed.to, offer: agreed.offer, agreement: agreed.agreement }))
    else if (not(group.servesIt())) Set()
    else if (not(group.isNamed()))
      Set(Names({ from: id, number: group.number, version: group.version }))
    else if (group.last != 0)
      Set(IsRight({ from: id, to: group.last, number: group.number }))
    else Set()
  }

  action does(id: int, new: Group, answers: Set[Message]): bool = all {
    groups' = groups.set(id, new),
    entries' = entries,
    messages' = messages.union(answers).union(new.asked(id)),
  }

  // What a group does without a message.

  action asksAgain(id: int): bool = does(id, groups.get(id), Set())
  // Its last offer no longer holds then.
  action offersTo(id: int, new: int): bool = {
    val group = groups.get(id)
    val offer = group.count + 1
    all {
      group.isSettled() and new != id,
      does(id, { ...group, offer: offer, count: offer },
        Set(Offers({ from: id, to: new, offer: offer }))),
    }
  }
  // A process joins or leaves. joining.qnt has the messages for this.
  action changesProcesses(id: int): bool = {
    val group = groups.get(id)
    all {
      group.agreed == NOTHING_AGREED and (group.number == 0 or group.isSettled()),
      does(id, { ...group, version: group.version + 1, named: Set() }, Set()),
    }
  }
  // The shard merges with one that has a higher number, or something else happens to it
  // inside of its group. The entries do not change, so the ones that are right stay so.
  action getsNumber(id: int, number: int): bool = {
    val group = groups.get(id)
    all {
      group.servesIt() and group.last == 0 and group.number < number,
      does(id, { ...group, number: number, offer: 0 }, Set()),
    }
  }

  // What the receiver of a message does. Each message can come at any time, and again.
  action gets(message: Message): bool = match message {
    | Offers(m) => {
        val group = groups.get(m.to)
        val agreement = group.count + 1
        all {
          // A group that still has the shard gets only old offers, so it ignores them.
          group.number == 0 and group.agreed == NOTHING_AGREED,
          does(m.to, { ...group, count: agreement,
            agreed: { to: m.from, offer: m.offer, agreement: agreement } }, Set()),
        }
      }
    | Agrees(m) => {
        val group = groups.get(m.to)
        val holds = group.offer == m.offer
        val leaves = Leaves(
          { from: m.to, to: m.from, agreement: m.agreement, number: group.number })
        val refuses = Refuses({ to: m.from, agreement: m.agreement })
        any {
          // All entries must name its present processes. If not, a late message could
          // still change them while the shard is on its way.
          all {
            holds and group.isSettled(),
            does(m.to, { ...group,
              left: { to: m.from, agreement: m.agreement }, offer: 0 }, Set(leaves)),
          },
          // The group no longer wants to, or it cannot. From now on, the offer no longer
          // holds. So it cannot leave for this agreement later.
          all { holds, does(m.to, { ...group, offer: 0 }, Set(refuses)) },
          all { not(holds), does(m.to, group,
            if (group.left == { to: m.from, agreement: m.agreement }) Set(leaves)
            else Set(refuses)) },
        }
      }
    | Leaves(m) => {
        val group = groups.get(m.to)
        all {
          group.agreed.agreement == m.agreement,
          does(m.to, { ...group, number: m.number + 1, last: m.from, named: Set(),
            agreed: NOTHING_AGREED }, Set()),
        }
      }
    | Refuses(m) => {
        val group = groups.get(m.to)
        all {
          group.agreed.agreement == m.agreement,
          does(m.to, { ...group, agreed: NOTHING_AGREED }, Set()),
        }
      }
    // This one goes to the group that has the entry of this key.
    | Names(m) => {
        nondet key = entries.keys().oneOf()
        val old = entries.get(key)
        all {
          old == m or old.number < m.number or
            (old.number == m.number and old.version < m.version),
          entries' = entries.set(key, m),
          groups' = groups,
          messages' = messages.union(Set(IsNamed(
            { to: m.from, key: key, number: m.number, version: m.version }))),
        }
      }
    | IsNamed(m) => {
        val group = groups.get(m.to)
        all {
          group.number == m.number and group.version == m.version,
          does(m.to, { ...group, named: group.named.union(Set(m.key)) }, Set()),
        }
      }
    // If the group has let the shard go before, it only answers again.
    | IsRight(m) => {
        val group = groups.get(m.to)
        all {
          group.number < m.number,
          does(m.to, { ...group, number: 0, left: NOBODY, named: Set() },
            Set(LetsGo({ to: m.from, number: m.number }))),
        }
      }
    | LetsGo(m) => {
        val group = groups.get(m.to)
        all { group.number == m.number, does(m.to, { ...group, last: 0 }, Set()) }
      }
  }
  // Nobody gets it, unless someone sends it again.
  action loses(message: Message): bool = all {
    messages.contains(message),
    messages' = messages.exclude(Set(message)),
    groups' = groups,
    entries' = entries,
  }
}
