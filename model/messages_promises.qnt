// MESSAGES PROMISES: groups that only send messages keep the contract of a move.
//
// Proof for messages.qnt, and proof that compares it with moves.qnt. It also shows that
// every move ends. All of this is also true if messages get lost.
//
// HOW THE PROOF WORKS
//
// The checker tries every order of steps. It runs the real groups and one simple move
// side by side. After each step, both must look the same from outside:
//
//   real groups    OfferShard arrives     AcceptOffer arrives    ShardReleased arrives
//   simple move    ( nothing changes )    release                receive
//
// Most messages finish no step of the contract. These do, but only if the group that gets
// them still waits for them:
//
//   AcceptOffer         release, if the old group still wants to move the shard
//   ShardReleased       receive
//   UpdateRouteEntry    update of one entry
//   AllEntriesUpdated   delete the old copy
//
// A member change is one step in both. shardGetsHigherVersion is no step of the contract:
// no caller can see the version.
//
// Two times, a message does not say what happens: the old group can release the shard or
// withdraw its offer, and UpdateRouteEntry is for all keys, but updates the entry of one.
// The proof makes these choices, and gives them to the real code. So it knows before each
// step what gets finished, and does not ask the real code for this.
//
// WHAT IT DOES NOT SHOW
//
// It does not show that the groups accept each step that the contract allows. Only
// everyMoveEnds shows that something happens at all. The content of the shard is not in
// messages.qnt, so its version stands for it, see newGroupGetsReleasedShard.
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

  // ===== 2. THE SIMPLE MOVE THAT RUNS BESIDE THE REAL GROUPS =====

  // In place of the processes of a group, there is a pair: the group, and the version of
  // its members.
  var simpleMove: ShardMove[(int, int)]

  var lostMessageCount: int

  // ===== 3. HOW THE REAL GROUPS LOOK FROM OUTSIDE =====

  // The move that all groups together look like.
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

  // What a real group answers to a caller who asks it for the shard. This is the rule in
  // the header of messages.qnt. If the group has accepted an offer, it does not know
  // whether the shard is on its way. So it first asks the old group. The look into the
  // old group here stands for its AcceptOffer and the reply.
  def realAnswerToCaller(id: int): AnswerToCaller = {
    val group = groups.get(id)
    val accepted = group.acceptedOffer
    val receiver = { newGroup: id, answerNumber: accepted.answerNumber }
    if (servesShard(group)) ShardIsHere
    else if (hasShardContent(group)) ShardWentTo(group.releasedTo.newGroup)
    else if (accepted != NO_ACCEPTED_OFFER and
      groups.get(accepted.oldGroup).releasedTo == receiver) ShardIsArriving
    else ShardIsUnknown
  }

  // ===== 4. THE STEP THAT A MESSAGE FINISHES =====

  // All of this is about the state before the message arrives. If the group that gets it
  // no longer waits for it, the message finishes no step.

  def finishesRelease(
    message: { from: int, to: int, offerNumber: int, answerNumber: int },
    stillWantsToMove: bool
  ): bool = {
    val oldGroup = groups.get(message.to)
    and {
      oldGroup.openOffer == message.offerNumber,
      stillWantsToMove,
      canOfferShard(oldGroup),
    }
  }

  def finishesReceive(
    message: { from: int, to: int, answerNumber: int, shardVersion: int }
  ): bool = groups.get(message.to).acceptedOffer.answerNumber == message.answerNumber

  def finishesDelete(message: { from: int, to: int, shardVersion: int }): bool = {
    val oldGroup = groups.get(message.to)
    hasShardContent(oldGroup) and oldGroup.shardVersion < message.shardVersion
  }

  // The entry names other processes after this message. If only the version of the shard
  // is new, no caller can see it. This can also happen while the shard is on its way.
  pure def finishesRouteUpdate(newEntry: RouteEntry, oldEntry: RouteEntry): bool = or {
    oldEntry.shardVersion == newEntry.shardVersion and
      oldEntry.membersVersion < newEntry.membersVersion,
    oldEntry.shardVersion < newEntry.shardVersion and
      { ...oldEntry, shardVersion: newEntry.shardVersion } != newEntry,
  }

  // The simple move after this message.
  def simpleMoveAfterMessage(
    message: Message, stillWantsToMove: bool, key: int
  ): ShardMove[(int, int)] = match message {
    | AcceptOffer(m) =>
        if (finishesRelease(m, stillWantsToMove)) moveAfterRelease(simpleMove, m.from)
        else simpleMove
    | ShardReleased(m) =>
        if (finishesReceive(m)) moveAfterReceive(simpleMove) else simpleMove
    | UpdateRouteEntry(newEntry) =>
        if (finishesRouteUpdate(newEntry, routeEntries.get(key)))
          moveAfterRouteUpdate(simpleMove, key)
        else simpleMove
    | AllEntriesUpdated(m) =>
        if (finishesDelete(m)) moveAfterDeletingOldCopy(simpleMove) else simpleMove
    | _ => simpleMove
  }

  // ===== 5. THE PROMISES: true after every step =====

  // BEFORE: a step of the contract can finish next only if the contract allows it. Also,
  // the group that takes the step is the one that the contract means.
  val finishedStepsAreAllowed = and {
    sentMessages.forall(message => match message {
      | AcceptOffer(m) => finishesRelease(m, true) implies
          m.to == simpleMove.currentGroup and moveAllowsRelease(simpleMove, m.from)
      | ShardReleased(m) => finishesReceive(m) implies
          m.to == simpleMove.nextGroup and moveAllowsReceive(simpleMove)
      | UpdateRouteEntry(newEntry) =>
          routeEntries.keys().exists(key =>
            finishesRouteUpdate(newEntry, routeEntries.get(key))) implies
              newEntry.group == simpleMove.currentGroup and
                moveAllowsRouteUpdate(simpleMove)
      | AllEntriesUpdated(m) => finishesDelete(m) implies
          m.to == simpleMove.groupWithOldCopy and moveAllowsDelete(simpleMove)
      | _ => true
    }),
    groups.keys().forall(id => {
      val group = groups.get(id)
      val canChangeMembers = group.acceptedOffer == NO_ACCEPTED_OFFER and
        (hasShardContent(group) implies canOfferShard(group))
      canChangeMembers implies moveAllowsMemberChange(simpleMove, id)
    }),
  }

  // AFTER: nobody can tell the real groups from the simple move. So all that the other
  // files prove with moves.qnt is also true for groups that only send messages.
  val looksLikeSimpleMove = asSimpleMove == simpleMove

  // ASK A GROUP: a caller gets the answer that the contract says.
  val callersGetTheRightAnswer = groups.keys().forall(id =>
    realAnswerToCaller(id) == answerToCaller(simpleMove, id))

  // RECEIVE: the new group gets the content that the old one had when it released the
  // shard. When ShardReleased arrives, the old group still has this copy, and its version
  // is the one in the message. After that, the new group has the next version.
  val newGroupGetsReleasedShard = and {
    sentMessages.forall(message => match message {
      | ShardReleased(m) => finishesReceive(m) implies and {
          groups.get(m.from).shardVersion == m.shardVersion,
          groups.get(m.from).releasedTo ==
            { newGroup: m.to, answerNumber: m.answerNumber },
        }
      | _ => true
    }),
    groups.keys().forall(id => {
      val group = groups.get(id)
      group.previousGroup != 0 implies {
        val oldGroup = groups.get(group.previousGroup)
        hasShardContent(oldGroup) implies group.shardVersion == oldGroup.shardVersion + 1
      }
    }),
  }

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

  val allPromisesHold = and {
    finishedStepsAreAllowed,
    looksLikeSimpleMove,
    callersGetTheRightAnswer,
    newGroupGetsReleasedShard,
    atMostOneGroupServes,
    everyGroupKnowsWhatIsTrue,
  }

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

  // ===== 6. THE STEPS: the real groups and the simple move side by side =====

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
      simpleMove' = {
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
    lostMessageCount' = lostMessageCount,
    any {
      {
        nondet id = groups.keys().oneOf()
        all { groupRepeatsRequest(id), simpleMove' = simpleMove }
      },
      {
        nondet message = sentMessages.filter(m =>
          groups.keys().forall(id => not(isOfferTo(m, id)))).oneOf()
        nondet stillWantsToMove = Set(true, false).oneOf()
        nondet key = routeEntries.keys().oneOf()
        all {
          receiveMessage(message, stillWantsToMove, key),
          simpleMove' = simpleMoveAfterMessage(message, stillWantsToMove, key),
        }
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
      lostMessageCount' = lostMessageCount,
      any {
        {
          nondet newGroup = groups.keys().oneOf()
          all {
            shardCanGoOn and canCountFurther,
            groupOffersShard(id, newGroup),
            simpleMove' = simpleMove,
          }
        },
        {
          nondet offer = sentMessages.filter(m => isOfferTo(m, id)).oneOf()
          all {
            canCountFurther,
            receiveMessage(offer, false, 1),
            simpleMove' = simpleMove,
          }
        },
        all {
          group.membersVersion <= MAX_MEMBER_CHANGES,
          groupChangesMembers(id),
          simpleMove' =
            moveAfterMemberChange(simpleMove, id, (id, group.membersVersion + 1)),
        },
        all {
          shardCanGoOn,
          shardGetsHigherVersion(id, group.shardVersion + 1),
          simpleMove' = simpleMove,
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
      simpleMove' = simpleMove,
    }
  }

  pure def isOfferTo(message: Message, id: int): bool =
    match message { | OfferShard(m) => m.to == id | _ => false }
}

// ===== 7. THE PROOFS: each one goes through every case for its sizes =====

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
