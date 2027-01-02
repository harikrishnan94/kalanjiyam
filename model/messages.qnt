// MESSAGES: how groups move a shard when they can only send messages.
//
// Real model. messages_promises.qnt proves that it keeps the contract in moves.qnt.
//
// THE STORY
//
// No group can look into another one. It only gets messages, and each message can get
// lost, come late, or come many times. A shard moves like this:
//
//   old group                      new group
//   OfferShard       -------->                       The old group can still say no.
//                    <--------  AcceptOffer          From now on, the new group does not
//                                                    change its members.
//   ShardReleased    -------->                       The old group has stopped serving
//                                                    the shard. The new group copies it,
//                                                    and starts to serve it.
//                    <--------  AllEntriesUpdated    All ROUTE entries name the new
//                                                    group.
//   OldCopyDeleted   -------->                       The move is over.
//
// Before AllEntriesUpdated, the new group must get its ROUTE entries updated. They are in
// the shard above, which can be in any group:
//
//   new group                      group with the ROUTE entry
//   UpdateRouteEntry -------->
//                    <--------  RouteEntryUpdated    Once for each key of the shard.
//
// Lost messages do no harm, because the group that waits asks again. In a move, this is
// always the new group. After a member change, it is the group that serves the shard.
// What it asks follows from its state. So it can ask again at any time, also after it got
// a new leader. The other side answers every time, also if it has done its part long ago.
// Only OfferShard is not repeated. If it gets lost, no move starts, and the old group can
// make a new offer.
//
// Old messages do no harm, because everything that can change has a number that only goes
// up. The shard has a version that goes up with each move. The members of a group have a
// version that goes up when a process joins or leaves. Each group also counts its offers
// and its answers.
//
// Each step here is one step of one group. transaction.qnt and raft.qnt show that a group
// can do this. So before the leader tells another group anything, it asks a majority
// whether it is still the leader, and it tells only what is visible in log.qnt.
//
// moves.qnt says what a group answers to a caller who asks it for the shard, see
// answerToCaller. The group can use only what it knows itself. Suppose that it
// has accepted an offer, but does not know yet whether the old group has released the
// shard. Then it first sends AcceptOffer again. The answer says whether the caller must
// wait.
//
// TAKEN AS TRUE
//
// - A message for a group finds it at some time, also if its members have changed. So a
//   process that has left must be able to say who is in the group now.
// - The content and the entries inside a shard stay as they are from ShardReleased on. So
//   it makes no difference when the new group copies them. transaction_refinement.qnt
//   shows this for the content: releasedContentStays.
// - The group that has a ROUTE entry can change too, because the shard above can move. It
//   takes its entries along. A group that no longer serves the shard above does not
//   answer UpdateRouteEntry, and the next one does.
//
// ONLY IN THE MODEL
//
// The model has one shard. With more shards, a group has one version of its members, and
// all the rest once for each shard. OfferShard and AcceptOffer then also name the shard.
// The version of a shard must then follow these rules:
//
// - After a split, both parts get the version of the shard.
// - After a merge, the new shard gets the higher version of the two.
// - If a level of the tree goes away, the shard above gets a higher version than both
//   had.
// - A shard on a new level gets a higher version than the shard above it.
//
// All four also end an open offer. So for each key on each level, nothing happens that
// this file does not allow. If the version goes up, it is the step
// shardGetsHigherVersion. If it stays the same, as after a split, the other group only
// gets the reply OfferWithdrawn. That can happen here too.
module messages {

  // ===== 1. WHAT THE DATA LOOKS LIKE =====

  // Groups and keys are numbers here.

  // What a ROUTE entry says: this group serves the shard.
  type RouteEntry = {
    group: int,
    // The version of the shard when the group asked for this entry.
    shardVersion: int,
    // The version of the members stands for the processes that the entry names.
    membersVersion: int,
  }

  type Message =
      // Old group: do you want this shard?
      OfferShard({ from: int, to: int, offerNumber: int })
      // New group: yes.
    | AcceptOffer({ from: int, to: int, offerNumber: int, answerNumber: int })
      // Old group: I no longer serve the shard, so you can copy it. This was its version.
    | ShardReleased({ from: int, to: int, answerNumber: int, shardVersion: int })
      // Old group: do not wait for the shard after this AcceptOffer. I will not release
      // it for this one, or that move is over long ago.
    | OfferWithdrawn({ to: int, answerNumber: int })
      // New group: put my present processes into the ROUTE entry.
    | UpdateRouteEntry(RouteEntry)
      // Group with the ROUTE entry: the entry of this key has them now.
    | RouteEntryUpdated({ to: int, key: int, shardVersion: int, membersVersion: int })
      // New group: all entries name me now, so you can delete your copy.
    | AllEntriesUpdated({ from: int, to: int, shardVersion: int })
      // Old group: I have deleted my copy.
    | OldCopyDeleted({ to: int, shardVersion: int })

  // What one group knows. It knows nothing else.
  type Group = {
    // Goes up when a process joins or leaves.
    membersVersion: int,
    // The version of the shard, or 0 if this group does not have its content.
    shardVersion: int,
    // The new group, and the number of its AcceptOffer, if this group has released the
    // shard.
    // If not, NOT_RELEASED.
    releasedTo: { newGroup: int, answerNumber: int },
    // The group that had the shard before. It is 0 once this group knows that the old
    // copy is deleted.
    previousGroup: int,
    // The keys whose ROUTE entries name its present processes, as far as it knows.
    keysWithUpdatedEntry: Set[int],
    // The number of its offer that still holds, or 0. It has at most one.
    openOffer: int,
    // The offer that it has accepted, until the old group replies. If there is none,
    // NO_ACCEPTED_OFFER.
    acceptedOffer: { oldGroup: int, offerNumber: int, answerNumber: int },
    // Gives each OfferShard and each new AcceptOffer of this group its own number.
    offerCounter: int,
  }
  pure val NOT_RELEASED = { newGroup: 0, answerNumber: 0 }
  pure val NO_ACCEPTED_OFFER = { oldGroup: 0, offerNumber: 0, answerNumber: 0 }

  // ===== 2. THE STATE: everything that can change =====

  var groups: int -> Group

  // The ROUTE entry of each key of the shard.
  var routeEntries: int -> RouteEntry

  // Every message that was sent, and did not get lost. A message stays here after someone
  // has received it. So it can come again.
  var sentMessages: Set[Message]

  // ===== 3. QUESTIONS ABOUT THE STATE: these change nothing =====

  // The group has the content of the shard. It can be an old copy.
  pure def hasShardContent(group: Group): bool = group.shardVersion != 0

  pure def servesShard(group: Group): bool =
    hasShardContent(group) and group.releasedTo == NOT_RELEASED

  // As far as the group knows, the ROUTE entries of all keys name its present processes.
  def allEntriesUpdated(group: Group): bool =
    group.keysWithUpdatedEntry == routeEntries.keys()

  // The last move of the shard is over, and all entries are right. So it can move again.
  def canOfferShard(group: Group): bool = and {
    servesShard(group),
    group.previousGroup == 0,
    allEntriesUpdated(group),
  }

  // What a group in this state asks for, again and again until it gets the answer. This
  // is at most one message.
  def requestsToRepeat(id: int, group: Group): Set[Message] = {
    val accepted = group.acceptedOffer
    if (accepted != NO_ACCEPTED_OFFER)
      Set(AcceptOffer({ from: id, to: accepted.oldGroup,
        offerNumber: accepted.offerNumber, answerNumber: accepted.answerNumber }))
    else if (not(servesShard(group)))
      Set()
    else if (not(allEntriesUpdated(group)))
      Set(UpdateRouteEntry({ group: id, shardVersion: group.shardVersion,
        membersVersion: group.membersVersion }))
    else if (group.previousGroup != 0)
      Set(AllEntriesUpdated(
        { from: id, to: group.previousGroup, shardVersion: group.shardVersion }))
    else Set()
  }

  // ===== 4. WHAT A GROUP DOES BY ITSELF: each action is one step =====

  // WHO    any group. All actions below that change what a group knows use this one.
  // WHAT   gets a new state, and sends these messages. It also sends what it must ask for
  //        in its new state.
  action groupActs(id: int, newState: Group, newMessages: Set[Message]): bool = all {
    groups' = groups.set(id, newState),
    routeEntries' = routeEntries,
    sentMessages' =
      sentMessages.union(newMessages).union(requestsToRepeat(id, newState)),
  }

  // WHO    any group
  // WHAT   sends its request again, because a message can get lost
  // WHEN   always. If the group waits for no answer, nothing changes.
  action groupRepeatsRequest(id: int): bool = groupActs(id, groups.get(id), Set())

  // WHO    the group that serves the shard
  // WHAT   offers the shard to another group. Its last offer no longer holds then.
  // WHEN   the last move is over, and all entries are right
  action groupOffersShard(id: int, newGroup: int): bool = {
    val group = groups.get(id)
    val offerNumber = group.offerCounter + 1
    all {
      canOfferShard(group),
      newGroup != id,
      groupActs(id, { ...group, openOffer: offerNumber, offerCounter: offerNumber },
        Set(OfferShard({ from: id, to: newGroup, offerNumber: offerNumber }))),
    }
  }

  // WHO    any group
  // WHAT   a process joins or leaves. joining.qnt has the messages for this. The entries
  //        of its shard name the old processes now, so it must update them again.
  // WHEN   the group takes part in no move, and all entries that lead to its shard are
  //        right
  action groupChangesMembers(id: int): bool = {
    val group = groups.get(id)
    val waitsForNoShard = group.acceptedOffer == NO_ACCEPTED_OFFER
    val shardIsSettled = not(hasShardContent(group)) or canOfferShard(group)
    val withNewMembers = { ...group, membersVersion: group.membersVersion + 1,
      keysWithUpdatedEntry: Set() }
    all {
      waitsForNoShard and shardIsSettled,
      groupActs(id, withNewMembers, Set()),
    }
  }

  // WHO    the group that serves the shard
  // WHAT   gives the shard a higher version, and its open offer no longer holds. This
  //        stands for a merge with a shard that has a higher version, or for another
  //        change of the shard inside of its group.
  // WHEN   the last move is over
  // NOTE   The ROUTE entries do not change. So the ones that are right stay right. With
  //        one shard, an open offer that still holds would do no harm. But after a
  //        merge, the offered shard is no longer there.
  action shardGetsHigherVersion(id: int, newVersion: int): bool = {
    val group = groups.get(id)
    all {
      servesShard(group),
      group.previousGroup == 0,
      group.shardVersion < newVersion,
      groupActs(id, { ...group, shardVersion: newVersion, openOffer: 0 }, Set()),
    }
  }

  // ===== 5. WHAT A GROUP DOES WITH A MESSAGE: each action is one step =====

  // A message can come at any time, and more than once. So each action first checks
  // whether the message is still of use.

  // WHO    the new group gets OfferShard
  // WHAT   accepts the offer. It sends AcceptOffer until the old group replies.
  // WHEN   it does not have the shard, and has accepted no other offer
  // NOTE   A group that still has the shard can only get old offers. So it ignores them.
  //        Set() means no extra message: groupActs adds the AcceptOffer by itself.
  action newGroupReceivesOffer(
    message: { from: int, to: int, offerNumber: int }
  ): bool = {
    val newGroup = groups.get(message.to)
    val answerNumber = newGroup.offerCounter + 1
    val accepted = { oldGroup: message.from, offerNumber: message.offerNumber,
      answerNumber: answerNumber }
    all {
      not(hasShardContent(newGroup)),
      newGroup.acceptedOffer == NO_ACCEPTED_OFFER,
      groupActs(message.to,
        { ...newGroup, acceptedOffer: accepted, offerCounter: answerNumber }, Set()),
    }
  }

  // WHO    the old group gets AcceptOffer
  // WHAT   one of three things:
  //        - It releases the shard, and says so.
  //        - It withdraws the offer, because it no longer wants to move the shard, or
  //          cannot. From now on, the offer no longer holds. So the group cannot release
  //          the shard for this AcceptOffer later.
  //        - If the offer no longer holds, it replies again. It says ShardReleased while
  //          it still has the copy that it has released for this AcceptOffer. If not, it
  //          says OfferWithdrawn. After a finished move this does no harm, because the
  //          new group no longer waits for this reply.
  // WHEN   always. But to release the shard, all entries must be right. If not, a late
  //        message could still change them while the shard is on its way.
  // NOTE   stillWantsToMove is the choice of the group. Its reasons are not here.
  action oldGroupReceivesAcceptance(
    message: { from: int, to: int, offerNumber: int, answerNumber: int },
    stillWantsToMove: bool
  ): bool = {
    val oldGroup = groups.get(message.to)
    val receiver = { newGroup: message.from, answerNumber: message.answerNumber }
    val offerStillHolds = oldGroup.openOffer == message.offerNumber
    val releasesShard = stillWantsToMove and canOfferShard(oldGroup)
    val wasReleasedForThis = oldGroup.releasedTo == receiver
    val released = ShardReleased({ from: message.to, to: message.from,
      answerNumber: message.answerNumber, shardVersion: oldGroup.shardVersion })
    val withdrawn =
      OfferWithdrawn({ to: message.from, answerNumber: message.answerNumber })
    any {
      all {
        offerStillHolds,
        releasesShard,
        groupActs(message.to, { ...oldGroup, releasedTo: receiver, openOffer: 0 },
          Set(released)),
      },
      all {
        offerStillHolds,
        not(releasesShard),
        groupActs(message.to, { ...oldGroup, openOffer: 0 }, Set(withdrawn)),
      },
      all {
        not(offerStillHolds),
        groupActs(message.to, oldGroup,
          if (wasReleasedForThis) Set(released) else Set(withdrawn)),
      },
    }
  }

  // WHO    the new group gets ShardReleased
  // WHAT   copies the shard, and starts to serve it. The shard gets a higher version. No
  //        ROUTE entry names the new group yet.
  // WHEN   it still waits for the reply to its AcceptOffer with this number
  action newGroupReceivesShard(
    message: { from: int, to: int, answerNumber: int, shardVersion: int }
  ): bool = {
    val newGroup = groups.get(message.to)
    val waitsForThis = newGroup.acceptedOffer.answerNumber == message.answerNumber
    val withShard = {
      ...newGroup,
      shardVersion: message.shardVersion + 1,
      previousGroup: message.from,
      keysWithUpdatedEntry: Set(),
      acceptedOffer: NO_ACCEPTED_OFFER,
    }
    all { waitsForThis, groupActs(message.to, withShard, Set()) }
  }

  // WHO    the new group gets OfferWithdrawn
  // WHAT   no longer waits for the shard
  // WHEN   it still waits for the reply to its AcceptOffer with this number
  action newGroupReceivesWithdrawal(message: { to: int, answerNumber: int }): bool = {
    val newGroup = groups.get(message.to)
    val waitsForThis = newGroup.acceptedOffer.answerNumber == message.answerNumber
    val withoutOffer = { ...newGroup, acceptedOffer: NO_ACCEPTED_OFFER }
    all { waitsForThis, groupActs(message.to, withoutOffer, Set()) }
  }

  // WHO    the group that has the ROUTE entry of a key gets UpdateRouteEntry
  // WHAT   puts the new entry in place of the old one, and answers
  // WHEN   the new entry is newer than the old one. If it is the same, the group only
  //        answers again, because its first answer can be lost.
  // NOTE   The message is for all keys of the shard. Each time it arrives, the entry of
  //        this one key is updated. The model does not say which group has this entry.
  action routeEntryIsUpdated(newEntry: RouteEntry, key: int): bool = {
    val oldEntry = routeEntries.get(key)
    val isTheSame = oldEntry == newEntry
    val shardIsNewer = oldEntry.shardVersion < newEntry.shardVersion
    val membersAreNewer = oldEntry.shardVersion == newEntry.shardVersion and
      oldEntry.membersVersion < newEntry.membersVersion
    val answer = RouteEntryUpdated({ to: newEntry.group, key: key,
      shardVersion: newEntry.shardVersion, membersVersion: newEntry.membersVersion })
    all {
      isTheSame or shardIsNewer or membersAreNewer,
      routeEntries' = routeEntries.set(key, newEntry),
      groups' = groups,
      sentMessages' = sentMessages.union(Set(answer)),
    }
  }

  // WHO    the group that serves the shard gets RouteEntryUpdated
  // WHAT   remembers that the entry of this key is right
  // WHEN   the answer is about the present version of the shard and of its members
  action newGroupReceivesEntryUpdated(
    message: { to: int, key: int, shardVersion: int, membersVersion: int }
  ): bool = {
    val newGroup = groups.get(message.to)
    val updatedKeys = newGroup.keysWithUpdatedEntry.union(Set(message.key))
    all {
      newGroup.shardVersion == message.shardVersion,
      newGroup.membersVersion == message.membersVersion,
      groupActs(message.to, { ...newGroup, keysWithUpdatedEntry: updatedKeys }, Set()),
    }
  }

  // WHO    the old group gets AllEntriesUpdated
  // WHAT   deletes its copy, and says so. If it has deleted the copy before, it only
  //        answers again.
  // WHEN   its own version of the shard is older than the one in the message. It is 0 if
  //        the group has deleted its copy before.
  action oldGroupDeletesCopy(
    message: { from: int, to: int, shardVersion: int }
  ): bool = {
    val oldGroup = groups.get(message.to)
    val withoutShard = { ...oldGroup, shardVersion: 0, releasedTo: NOT_RELEASED,
      keysWithUpdatedEntry: Set() }
    all {
      oldGroup.shardVersion < message.shardVersion,
      groupActs(message.to, withoutShard, Set(OldCopyDeleted(
        { to: message.from, shardVersion: message.shardVersion }))),
    }
  }

  // WHO    the new group gets OldCopyDeleted
  // WHAT   knows now that the move is over
  // WHEN   the answer is about the present version of the shard
  action newGroupReceivesCopyDeleted(message: { to: int, shardVersion: int }): bool = {
    val newGroup = groups.get(message.to)
    val isForThisMove = newGroup.shardVersion == message.shardVersion
    all {
      isForThisMove,
      groupActs(message.to, { ...newGroup, previousGroup: 0 }, Set()),
    }
  }

  // ===== 6. THE NETWORK =====

  // A message arrives. Here m is what is in the message. The other two say what the
  // message itself does not say. Each one counts only for one kind of message.
  action receiveMessage(message: Message, stillWantsToMove: bool, key: int): bool =
    match message {
      | OfferShard(m) => newGroupReceivesOffer(m)
      | AcceptOffer(m) => oldGroupReceivesAcceptance(m, stillWantsToMove)
      | ShardReleased(m) => newGroupReceivesShard(m)
      | OfferWithdrawn(m) => newGroupReceivesWithdrawal(m)
      | UpdateRouteEntry(m) => routeEntryIsUpdated(m, key)
      | RouteEntryUpdated(m) => newGroupReceivesEntryUpdated(m)
      | AllEntriesUpdated(m) => oldGroupDeletesCopy(m)
      | OldCopyDeleted(m) => newGroupReceivesCopyDeleted(m)
    }

  // A message gets lost. Nobody receives it, unless someone sends it again.
  action networkLosesMessage(message: Message): bool = all {
    sentMessages.contains(message),
    sentMessages' = sentMessages.exclude(Set(message)),
    groups' = groups,
    routeEntries' = routeEntries,
  }
}
