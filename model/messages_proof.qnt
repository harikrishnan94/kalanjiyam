// Proof for messages.qnt: it acts like moves.qnt, and every move ends, also if messages
// get lost. The sizes are at the end.
module messages_promises {
  import moves.* from "./moves"
  import messages.* from "./messages"

  const GROUPS: int
  // How many keys the shard has.
  const KEYS: int
  // The checker needs an end to these: how often the shard moves, how many offers and
  // agreements each group makes, and how many times each group changes its processes.
  const MOVES: int
  const COUNT: int
  const CHANGES: int
  // How many messages get lost. A message that is not lost can still never come. So only
  // the proof that moves end needs this.
  const LOSSES: int

  // What the shard looked like one step before. A group and a version stand for the
  // processes.
  var last: Move[(int, int)]
  var lost: int

  // The simple move that this looks like. The newest group that has the shard has the
  // highest number.
  def whole: Move[(int, int)] = {
    val ids = groups.keys()
    val has = ids.fold(1, (newest, g) =>
      if (groups.get(g).number > groups.get(newest).number) g else newest)
    val left = groups.get(has).left
    {
      has: has,
      gets: if (left == NOBODY) has else left.to,
      keeps: ids.exclude(Set(has)).filter(g => groups.get(g).number != 0)
        .fold(has, (_, g) => g),
      groups: ids.mapBy(g => (g, groups.get(g).version)),
      entries: entries.keys().mapBy(k => (entries.get(k).from, entries.get(k).version)),
    }
  }

  val actsLikeAMove = last.isMoveStep(whole)
  // At most one group serves the shard, and at most one more still keeps it.
  val oneOwner = and {
    groups.keys().filter(g => groups.get(g).servesIt()).size() <= 1,
    groups.keys().filter(g => groups.get(g).number != 0).size() <= 2,
  }
  // What a group knows itself is right. If it serves the shard, then so it is. If it has
  // not agreed to get the shard, then the shard is not on its way there. If it has, then
  // the old group knows whether callers must wait.
  val groupsKnow = groups.keys().forall(id => {
    val group = groups.get(id)
    val left = { to: id, agreement: group.agreed.agreement }
    and {
      group.servesIt() == whole.isAt(id),
      group.isSettled() implies whole.isOver() and whole.isRight(),
      (whole.has != whole.gets and whole.gets == id) == (
        group.agreed != NOTHING_AGREED and groups.get(group.agreed.to).left == left),
    }
  })
  val safe = and { actsLikeAMove, oneOwner, groupsKnow }

  // Every move ends, all entries become right, and no group is bound by an agreement
  // forever. This takes as true that a message comes at some time if it is sent again and
  // again.
  temporal movesEnd = strongFair(answers, (groups, entries, messages)) implies and {
    always(eventually(whole.isOver() and whole.isRight())),
    1.to(GROUPS).forall(g => always(eventually(
      groups.get(g).agreed == NOTHING_AGREED and groups.get(g).last == 0))),
  }

  // The first group has the shard, and all entries name it.
  action start = {
    pure val none = { version: 1, number: 0, left: NOBODY, last: 0, named: Set(),
      offer: 0, agreed: NOTHING_AGREED, count: 0 }
    all {
      groups' = 1.to(GROUPS).mapBy(g =>
        if (g == 1) { ...none, number: 1, named: 1.to(KEYS) } else none),
      entries' = 1.to(KEYS).mapBy(_ => { from: 1, number: 1, version: 1 }),
      messages' = Set(),
      last' = { has: 1, gets: 1, keeps: 1, groups: 1.to(GROUPS).mapBy(g => (g, 1)),
        entries: 1.to(KEYS).mapBy(_ => (1, 1)) },
      lost' = 0,
    }
  }
  action step = any {
    answers,
    {
      nondet id = groups.keys().oneOf()
      val group = groups.get(id)
      all {
        last' = whole,
        lost' = lost,
        any {
          {
            nondet new = groups.keys().oneOf()
            all { group.number <= MOVES and group.count < COUNT, offersTo(id, new) }
          },
          {
            nondet message = messages.filter(m => isOfferTo(m, id)).oneOf()
            all { group.count < COUNT, gets(message) }
          },
          all { group.version <= CHANGES, changesProcesses(id) },
          all { group.number <= MOVES, getsNumber(id, group.number + 1) },
        },
      }
    },
    {
      nondet message = messages.oneOf()
      all { lost < LOSSES, lost' = lost + 1, last' = whole, loses(message) }
    },
  }
  // Everything that brings a move to its end.
  action answers = all {
    last' = whole,
    lost' = lost,
    any {
      {
        nondet id = groups.keys().oneOf()
        asksAgain(id)
      },
      {
        nondet message = messages.filter(m =>
          groups.keys().forall(g => not(isOfferTo(m, g)))).oneOf()
        gets(message)
      },
    },
  }
  pure def isOfferTo(message: Message, id: int): bool =
    match message { | Offers(m) => m.to == id | _ => false }
}

// The proofs. Each one goes through every case for its numbers. The number of the shard
// goes up with each move, and also without one.

// 4 groups, a shard with 1 key, and 2 moves.
module messages_groups {
  import messages_promises(
    GROUPS = 4, KEYS = 1, MOVES = 2, COUNT = 2, CHANGES = 1, LOSSES = 0).*
}

// 3 groups, a shard with 2 keys, and 2 moves.
module messages_keys {
  import messages_promises(
    GROUPS = 3, KEYS = 2, MOVES = 2, COUNT = 2, CHANGES = 1, LOSSES = 0).*
}

// 2 groups, a shard with 1 key, and 3 moves.
module messages_moves {
  import messages_promises(
    GROUPS = 2, KEYS = 1, MOVES = 3, COUNT = 3, CHANGES = 2, LOSSES = 0).*
}

// 2 groups, a shard with 1 key, 2 moves, and 2 lost messages. This one and the next also
// show that every move ends.
module messages_end {
  import messages_promises(
    GROUPS = 2, KEYS = 1, MOVES = 2, COUNT = 2, CHANGES = 1, LOSSES = 2).*
}

// 3 groups, a shard with 1 key, and 1 lost message.
module messages_end_groups {
  import messages_promises(
    GROUPS = 3, KEYS = 1, MOVES = 1, COUNT = 2, CHANGES = 1, LOSSES = 1).*
}
