// MESSAGES PROMISES: messages move a shard as moves.qnt says, and every move ends.
//
// Proof for messages.qnt. This is also true if messages get lost.
//
// HOW THE PROOF WORKS
//
// The checker tries every order of steps, and looks at each state. asSimpleMove turns the
// state of all groups into one simple move, as in moves.qnt. Then each step here must be
// one that moves.qnt allows.
module messages_promises {
  import moves.* from "./moves"
  import messages.* from "./messages"

  // ===== 1. THE SIZES: each proof at the end sets them =====

  const GROUP_COUNT: int
  // How many keys the shard has.
  const KEY_COUNT: int

  // The checker needs an end to all that can go on forever. So these are limits.

  // The shard moves, or gets a higher version, at most this many times.
  const MAX_MOVES: int
  // How many offers and answers each group makes.
  const MAX_OFFERS: int
  // How many times the members of each group change.
  const MAX_MEMBER_CHANGES: int
  // How many messages get lost. Most proofs need no lost messages: there, a message can
  // also wait forever, which is the same. Only the proof that every move ends needs them,
  // because it takes as true that messages come at some time.
  const MAX_LOST_MESSAGES: int

  // ===== 2. WHAT THE PROOF REMEMBERS =====

  // What the move looked like one step before. In place of the processes of a group,
  // there is a pair: the group, and the version of its members.
  var stateBefore: ShardMove[(int, int)]
  var lostMessageCount: int

  // ===== 3. WHAT THE REAL MODEL LOOKS LIKE FROM OUTSIDE =====

  // The simple move that all groups together look like.
  def asSimpleMove: ShardMove[(int, int)] = {
    val ids = groups.keys()
    // Goes through all groups, and keeps the one with the highest version of the shard.
    val currentGroup = ids.fold(1, (newest, id) =>
      if (groups.get(id).shardVersion > groups.get(newest).shardVersion) id else newest)
    val releasedTo = groups.get(currentGroup).releasedTo
    val groupsWithOldCopy = ids.filter(id =>
      id != currentGroup and hasShardContent(groups.get(id)))
    {
      currentGroup: currentGroup,
      nextGroup: if (releasedTo == NOT_RELEASED) currentGroup else releasedTo.newGroup,
      // Takes the one group in this set, or the current group if the set is empty.
      groupWithOldCopy: groupsWithOldCopy.fold(currentGroup, (_, id) => id),
      groupMembers: ids.mapBy(id => (id, groups.get(id).membersVersion)),
      routeEntries: routeEntries.keys().mapBy(key =>
        (routeEntries.get(key).group, routeEntries.get(key).membersVersion)),
    }
  }

  // ===== 4. THE PROMISES =====

  // Each step here is a step that moves.qnt allows, or it changes nothing there. So all
  // that the other files prove with moves.qnt is also true for groups that only send
  // messages.
  val everyStepIsAMoveStep = isAllowedMoveStep(stateBefore, asSimpleMove)

  // At most one group serves the shard. At most one more still has its old copy.
  val atMostOneGroupServes = and {
    groups.keys().filter(id => servesShard(groups.get(id))).size() <= 1,
    groups.keys().filter(id => hasShardContent(groups.get(id))).size() <= 2,
  }

  // What a group knows itself is right. So it can answer a caller without the others:
  //
  // - If it thinks that it serves the shard, then it does.
  // - If it thinks that the last move is over and all entries are right, so it is.
  // - If it has accepted no offer, then the shard is not on its way to it.
  // - If it has accepted one, then the old group knows whether the shard is on its way.
  //   Then the caller must wait.
  val everyGroupKnowsWhatIsTrue = groups.keys().forall(id => {
    val group = groups.get(id)
    val accepted = group.acceptedOffer
    val receiver = { newGroup: id, answerNumber: accepted.answerNumber }
    val shardIsOnItsWayHere = asSimpleMove.currentGroup != asSimpleMove.nextGroup and
      asSimpleMove.nextGroup == id
    and {
      servesShard(group) == isServedBy(asSimpleMove, id),
      canOfferShard(group) implies
        isMoveFinished(asSimpleMove) and routeEntriesAreRight(asSimpleMove),
      shardIsOnItsWayHere == (accepted != NO_ACCEPTED_OFFER and
        groups.get(accepted.oldGroup).releasedTo == receiver),
    }
  })

  val allPromisesHold =
    and { everyStepIsAMoveStep, atMostOneGroupServes, everyGroupKnowsWhatIsTrue }

  // Every move ends, all entries become right, and no group waits forever for the answer
  // to an offer that it has accepted.
  //
  // This takes as true that a message comes at some time if it is sent again and again.
  // strongFair says this: if groupsAnswer is possible again and again, it happens.
  temporal everyMoveEnds =
    strongFair(groupsAnswer, (groups, routeEntries, sentMessages)) implies and {
      always(eventually(
        isMoveFinished(asSimpleMove) and routeEntriesAreRight(asSimpleMove))),
      1.to(GROUP_COUNT).forall(id => always(eventually(and {
        groups.get(id).acceptedOffer == NO_ACCEPTED_OFFER,
        groups.get(id).previousGroup == 0,
      }))),
    }

  // ===== 5. THE STEPS THAT THE CHECKER TRIES =====

  // Group 1 has the shard, and all entries name it.
  action start = {
    val allKeys = 1.to(KEY_COUNT)
    val allGroups = 1.to(GROUP_COUNT)
    pure val emptyGroup = {
      membersVersion: 1, shardVersion: 0, releasedTo: NOT_RELEASED, previousGroup: 0,
      keysWithUpdatedEntry: Set(), openOffer: 0, acceptedOffer: NO_ACCEPTED_OFFER,
      offerCounter: 0,
    }
    val firstGroup = { ...emptyGroup, shardVersion: 1, keysWithUpdatedEntry: allKeys }
    all {
      groups' = allGroups.mapBy(id => if (id == 1) firstGroup else emptyGroup),
      routeEntries' =
        allKeys.mapBy(_ => { group: 1, shardVersion: 1, membersVersion: 1 }),
      sentMessages' = Set(),
      stateBefore' = {
        currentGroup: 1, nextGroup: 1, groupWithOldCopy: 1,
        groupMembers: allGroups.mapBy(id => (id, 1)),
        routeEntries: allKeys.mapBy(_ => (1, 1)),
      },
      lostMessageCount' = 0,
    }
  }

  // Each step is one of these three.
  action step = any { groupsAnswer, somethingNewStarts, messageGetsLost }

  // Everything that brings a move to its end: a group asks again, or a message arrives
  // that is not an offer.
  action groupsAnswer = all {
    stateBefore' = asSimpleMove,
    lostMessageCount' = lostMessageCount,
    any {
      {
        nondet id = groups.keys().oneOf()
        groupRepeatsRequest(id)
      },
      {
        nondet message = sentMessages.filter(m =>
          groups.keys().forall(id => not(isOfferTo(m, id)))).oneOf()
        receiveMessage(message)
      },
    },
  }

  // Everything that starts something new. Here are the limits for the checker.
  action somethingNewStarts = {
    nondet id = groups.keys().oneOf()
    val group = groups.get(id)
    val canCountFurther = group.offerCounter < MAX_OFFERS
    val shardCanGoOn = group.shardVersion <= MAX_MOVES
    all {
      stateBefore' = asSimpleMove,
      lostMessageCount' = lostMessageCount,
      any {
        {
          nondet newGroup = groups.keys().oneOf()
          all { shardCanGoOn, canCountFurther, groupOffersShard(id, newGroup) }
        },
        {
          nondet offer = sentMessages.filter(m => isOfferTo(m, id)).oneOf()
          all { canCountFurther, receiveMessage(offer) }
        },
        all { group.membersVersion <= MAX_MEMBER_CHANGES, groupChangesMembers(id) },
        all { shardCanGoOn, shardGetsHigherVersion(id, group.shardVersion + 1) },
      },
    }
  }

  action messageGetsLost = {
    nondet message = sentMessages.oneOf()
    all {
      lostMessageCount < MAX_LOST_MESSAGES,
      lostMessageCount' = lostMessageCount + 1,
      stateBefore' = asSimpleMove,
      networkLosesMessage(message),
    }
  }

  pure def isOfferTo(message: Message, id: int): bool =
    match message { | OfferShard(m) => m.to == id | _ => false }
}

// ===== 6. THE PROOFS: each one goes through every case for its sizes =====

// The version of the shard goes up with each move. It can also go up without a move, and
// then this counts as a move here.

// 4 groups, a shard with 1 key, and 2 moves.
module messages_groups {
  import messages_promises(
    GROUP_COUNT = 4, KEY_COUNT = 1, MAX_MOVES = 2, MAX_OFFERS = 2,
    MAX_MEMBER_CHANGES = 1, MAX_LOST_MESSAGES = 0).*
}

// 3 groups, a shard with 2 keys, and 2 moves.
module messages_keys {
  import messages_promises(
    GROUP_COUNT = 3, KEY_COUNT = 2, MAX_MOVES = 2, MAX_OFFERS = 2,
    MAX_MEMBER_CHANGES = 1, MAX_LOST_MESSAGES = 0).*
}

// 2 groups, a shard with 1 key, and 3 moves.
module messages_moves {
  import messages_promises(
    GROUP_COUNT = 2, KEY_COUNT = 1, MAX_MOVES = 3, MAX_OFFERS = 3,
    MAX_MEMBER_CHANGES = 2, MAX_LOST_MESSAGES = 0).*
}

// 2 groups, a shard with 1 key, 2 moves, and 2 lost messages. This one and the next also
// show that every move ends.
module messages_end {
  import messages_promises(
    GROUP_COUNT = 2, KEY_COUNT = 1, MAX_MOVES = 2, MAX_OFFERS = 2,
    MAX_MEMBER_CHANGES = 1, MAX_LOST_MESSAGES = 2).*
}

// 3 groups, a shard with 1 key, and 1 lost message.
module messages_end_groups {
  import messages_promises(
    GROUP_COUNT = 3, KEY_COUNT = 1, MAX_MOVES = 1, MAX_OFFERS = 2,
    MAX_MEMBER_CHANGES = 1, MAX_LOST_MESSAGES = 1).*
}
