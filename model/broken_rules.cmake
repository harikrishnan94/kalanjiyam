# Shows that the proofs notice mistakes. Each check here breaks one rule in a copy of the
# model. It passes only if the promise that it names is then broken.

file(GLOB model_files CONFIGURE_DEPENDS *.qnt)

# In this file of the model, replaces the old text, which must be there exactly once.
function(add_broken_rule name file old new proof promise)
  set(copy ${CMAKE_CURRENT_BINARY_DIR}/broken/${name})
  file(COPY ${model_files} DESTINATION ${copy})
  file(READ ${file} text)
  string(REPLACE "${old}" "" rest "${text}")
  string(LENGTH "${text}" length)
  string(LENGTH "${rest}${old}" expected)
  if(NOT length EQUAL expected)
    message(FATAL_ERROR "${name}: ${file} does not have this text once: ${old}")
  endif()
  string(REPLACE "${old}" "${new}" text "${text}")
  file(WRITE ${copy}/${file} "${text}")

  if(proof MATCHES "^promises_")
    set(proofs promises.qnt)
  else()
    string(REGEX REPLACE "_.*" "_promises.qnt" proofs ${proof})
  endif()
  add_promise_check(broken.${name} ${copy}/${proofs} ${proof} ${promise} violation)
  set(next_port ${next_port} PARENT_SCOPE)
endfunction()

# The simple store.
add_broken_rule(
  store.check_ignores_other_writes store.qnt
  [[rangeIsUnchanged(keyRange, transaction.snapshot, store.content)),]]
  [[true),]]
  store_clients watchedRangesUnchangedAtCommit
)
add_broken_rule(
  store.watched_ranges_get_lost store.qnt
  [[{ ...transaction, commitRequest: request }]]
  [[{ ...transaction, commitRequest: { ...request, watchedRanges: Set() } }]]
  store_clients watchedRangesUnchangedAtCommit
)
add_broken_rule(
  store.transaction_leaves_its_range store.qnt
  [[usedRanges.forall(keyRange => rangeContains(allowedRange, keyRange))]]
  [[true]]
  store_keys watchedRangesUnchangedAtCommit
)
add_broken_rule(
  store.commits_without_a_request store.qnt
  [[transaction.commitRequest != NO_REQUEST,]]
  ""
  store_clients everyTransactionHasOneStatus
)
add_broken_rule(
  store.commits_twice store.qnt
  [[runningTransactions: runningWithout(store, Set(id)),]]
  [[runningTransactions: store.runningTransactions,]]
  store_clients everyTransactionHasOneStatus
)
add_broken_rule(
  store.aborted_transaction_commits store.qnt
  [[runningTransactions: runningWithout(store, ids),]]
  [[runningTransactions: store.runningTransactions,]]
  store_clients everyTransactionHasOneStatus
)
add_broken_rule(
  store.step_commits_after_a_conflict store.qnt
  [[canCommit(old, id) and new == storeAfterCommit(old, id)]]
  [[new == storeAfterCommit(old, id)]]
  store_clients storeStepCheckIsExact
)
add_broken_rule(
  store.step_changes_a_request store.qnt
  [[canRequestCommit(old, id, request) and new ==]]
  [[new ==]]
  store_clients storeStepCheckIsExact
)
add_broken_rule(
  store.step_starts_again store.qnt
  [[not(endedIds.contains(id)),]]
  [[true,]]
  store_clients storeStepCheckIsExact
)

# Finding a key, for groups that are only sets of processes.
add_broken_rule(
  route.group_does_not_wait_for_entries route.qnt
  [[      entriesPointTo(shard, id),
      groupsThatReleased(shard) == Set(),]]
  [[      groupsThatReleased(shard) == Set(),]]
  tree_five everyCallerCanFindItsKey
)
add_broken_rule(
  route.group_changes_while_another_keeps_its_shard route.qnt
  [[      entriesPointTo(shard, id),
      groupsThatReleased(shard) == Set(),]]
  [[      entriesPointTo(shard, id),]]
  tree_all everyCallerCanFindItsKey
)
add_broken_rule(
  route.process_joins_two_groups route.qnt
  [[groups.keys().forall(otherId =>
      not(groups.get(otherId).members.contains(process)))]]
  [[not(group.members.contains(process))]]
  tree_processes everyShardHasOneGroup
)
add_broken_rule(
  route.process_leaves_during_a_move route.qnt
  [[givesAndAwaitsNoShard(id),]]
  ""
  tree_all everyCallerCanFindItsKey
)
add_broken_rule(
  route.old_group_forgets_too_early route.qnt
  [[canDeleteOldCopy(shard, oldId),]]
  ""
  tree_shards everyCallerCanFindItsKey
)
add_broken_rule(
  route.shard_moves_again_too_early route.qnt
  [[canChangeShard(shard) and not(isRootShard(shard))]]
  [[not(isRootShard(shard))]]
  tree_shards callersWaitOnlyIfNoGroupServes
)
add_broken_rule(
  route.two_groups_merge_their_shards route.qnt
  [[groupServing(first) == groupServing(second),]]
  ""
  tree_shards everyShardHasOneGroup
)
add_broken_rule(
  route.merge_skips_a_shard route.qnt
  [[first.keyRange.end == second.keyRange.begin]]
  [[first.keyRange.end <= second.keyRange.begin]]
  tree_table_shards everyStepIsAnOwnersStep
)
add_broken_rule(
  route.groups_wait_for_each_other route.qnt
  [[shardsArrivingAt(groups, newId).contains(shard),]]
  [[shardsArrivingAt(groups, newId).contains(shard), newGroup.releasedShards == Map(),]]
  tree_ends everyMoveEnds
)
add_broken_rule(
  route.entries_stay_wrong tree_promises.qnt
  [[all { allServedShards.contains(shard), routeEntryIsUpdated(shard, key) },]]
  ""
  tree_ends everyGroupGetsToChangeMembers
)
add_broken_rule(
  route.level_is_added_twice route.qnt
  [[upper.level > newShard.level,
        groups.get(id).shards.get(upper).get(key).level < newShard.level,]]
  [[upper.level > newShard.level,]]
  tree_levels everyShardHasOneGroup
)
add_broken_rule(
  route.another_group_adds_a_level route.qnt
  [[groups.keys().filter(id =>
      coveredKeys.forall(key => shardsThatSkipLevel(id, key) != Set()))]]
  [[groups.keys()]]
  tree_levels everyCallerCanFindItsKey
)
add_broken_rule(
  route.another_group_removes_a_level route.qnt
  [[shardsServedBy(groups, id).exists(upper => hasEntryForShard(upper, key))),]]
  [[true),]]
  tree_levels everyCallerCanFindItsKey
)
add_broken_rule(
  route.level_is_removed_for_one_of_its_keys route.qnt
  [[keysInRange(shard.keyRange).forall(key =>
        shardsServedBy]]
  [[keysInRange(shard.keyRange).exists(key =>
        shardsServedBy]]
  tree_deep everyCallerCanFindItsKey
)
add_broken_rule(
  route.level_is_added_to_a_shard_on_its_way route.qnt
  [[shardsWithKey(shardsServedBy(groups, id), key).filter(upper => and {]]
  [[shardsWithKey(shardsStillWith(id), key).filter(upper => and {]]
  tree_deep everyCallerCanFindItsKey
)
add_broken_rule(
  route.level_is_removed_from_a_shard_on_its_way route.qnt
  [[shardsServedBy(groups, id).exists(upper => hasEntryForShard(upper, key))),]]
  [[group.shards.keys().exists(upper => hasEntryForShard(upper, key))),]]
  tree_deep everyCallerCanFindItsKey
)
add_broken_rule(
  route.request_does_not_say_the_level search.qnt
  [[.filter(shard => shard.level <= level)]]
  [[.fold(Set(), (lowest, shard) =>
      if (lowest.exists(other => other.level < shard.level)) lowest else Set(shard))]]
  tree_processes everyCallerCanFindItsKey
)
add_broken_rule(
  route.old_group_says_nothing search.qnt
  [[val ownShards = allGroups.get(id).shards.keys()]]
  [[val ownShards = shardsServedBy(allGroups, id)]]
  tree_shards everyCallerCanFindItsKey
)
add_broken_rule(
  route.new_group_says_nothing search.qnt
  [[val knownShards = ownShards.union(shardsArrivingAt(allGroups, id))]]
  [[val knownShards = ownShards]]
  tree_shards everyCallerCanFindItsKey
)
add_broken_rule(
  route.caller_trusts_every_cache search.qnt
  [[if (search.usedHintFromWrongGroup) Set()
      else searchesFromCache(topEntry, allProcesses, true)]]
  [[searchesFromCache(topEntry, allProcesses, true)]]
  tree_shards everyCallerCanFindItsKey
)
add_broken_rule(
  route.caller_must_ask_every_process search.qnt
  [[2 * members.exclude(askedProcesses).size() <= members.size()]]
  [[members.subseteq(askedProcesses)]]
  tree_five everyCallerCanFindItsKey
)

# The processes of a group, each with its log.
add_broken_rule(
  raft.half_is_enough raft.qnt
  [[2 * processes.size() > group.keys().size()]]
  [[2 * processes.size() >= group.keys().size()]]
  raft_four exactlyOneRealLeader
)
add_broken_rule(
  raft.entries_of_older_leaders_count raft.qnt
  [[group.get(p).term == group.get(leader).term,]]
  ""
  raft_four committedEntriesNeverChange
)
add_broken_rule(
  raft.leader_misses_entries raft.qnt
  [[voterTerm == candidateTerm and
        replicas.get(voter).log.length() <= replicas.get(candidate).log.length(),]]
  [[voterTerm == candidateTerm,]]
  raft_four committedEntriesNeverChange
)
add_broken_rule(
  raft.leader_needs_every_vote raft.qnt
  [[subset.contains(process) and isMajority(replicas, subset))]]
  [[subset == replicas.keys())]]
  raft_four groupSurvivesLostProcesses
)
add_broken_rule(
  raft.leader_asks_nobody raft.qnt
  [[majoritiesWith(process).map(majority =>]]
  [[Set(Set(process)).map(majority =>]]
  raft_four exactlyOneRealLeader
)
add_broken_rule(
  raft.two_leaders_have_the_same_term raft.qnt
  [[term: old.term + 1 }]]
  [[term: old.term }]]
  raft_four exactlyOneRealLeader
)
add_broken_rule(
  raft.any_process_adds_entries raft.qnt
  [[believesItIsLeader(leader),
      not(startsShardMove]]
  [[not(startsShardMove]]
  raft_four everyStepIsALogStep
)
add_broken_rule(
  raft.late_message_removes_entries raft.qnt
  [[old.term == source.term and old.log.length() < count]]
  [[old.term == source.term]]
  raft_four committedEntriesNeverChange
)
add_broken_rule(
  raft.old_leader_changes_a_replica raft.qnt
  [[leaderIsNewer or getsMoreEntries,]]
  ""
  raft_four exactlyOneRealLeader
)
add_broken_rule(
  raft.process_leaves_before_entries_are_safe raft.qnt
  [[majorityHasEntries(newGroup, leader, committedCount(leader)),]]
  ""
  raft_joins committedEntriesNeverChange
)
add_broken_rule(
  raft.member_change_overtakes_entries raft.qnt
  [[majorityHasEntries(newGroup, leader, memberChangePosition),]]
  ""
  raft_joins memberChangeWaitsForEarlierEntries
)
add_broken_rule(
  raft.new_group_does_not_agree raft.qnt
  [[majorityHasEntries(newGroup, leader, memberChangePosition),
    majorityHasEntries(newGroup, leader, committedCount(leader)),]]
  ""
  raft_joins callerFindsTheLeader
)
add_broken_rule(
  raft.another_process_changes_the_group raft.qnt
  [[memberChangePosition != NO_MEMBER_CHANGE,
    isRealLeader(leader),]]
  [[memberChangePosition != NO_MEMBER_CHANGE,]]
  raft_joins exactlyOneRealLeader
)
add_broken_rule(
  raft.members_change_during_a_shard_move raft.qnt
  [[not(isShardMovingAfter(replicas.get(leader).log)),]]
  ""
  raft_joins membersStayDuringShardMove
)
add_broken_rule(
  raft.shard_move_starts_during_a_member_change raft.qnt
  [[not(startsShardMove and memberChangeWaits and isRealLeader(leader)),]]
  ""
  raft_joins membersStayDuringShardMove
)
add_broken_rule(
  raft.new_leader_keeps_a_member_change_that_it_misses raft.qnt
  [[if (canHaveMemberChange)]]
  [[if (true)]]
  raft_joins_entries membersStayDuringShardMove
)
add_broken_rule(
  raft.new_member_counts_too_early raft.qnt
  [[group.put(newProcess, group.get(leader))]]
  [[group.put(newProcess, { ...group.get(leader), log: [] })]]
  raft_joins newMemberHoldsNothingUp
)
add_broken_rule(
  raft.step_loses_committed_entries log.qnt
  [[canCommitUpTo(old, new.committedCount),]]
  ""
  raft_four logStepCheckIsExact
)

# Transactions of a group.
add_broken_rule(
  transaction.write_does_not_end_the_transaction transaction.qnt
  [[requestStaysInRange(request, transaction.shard),
      transactions' = transactions.set(id, { ...transaction, canStillWrite: false }),]]
  [[requestStaysInRange(request, transaction.shard),
      transactions' = transactions,]]
  transaction_clients everyStepIsAGroupStep
)
add_broken_rule(
  transaction.another_leader_takes_the_write transaction.qnt
  [[logAfterAppend(log, transaction.leaderTerm, writeEntry)]]
  [[logAfterAppend(log, log.leaderTerm, writeEntry)]]
  transaction_clients everyStepIsAGroupStep
)
add_broken_rule(
  transaction.write_leaves_its_shard transaction.qnt
  [[requestStaysInRange(request, transaction.shard),]]
  ""
  transaction_splits everyStepIsAGroupStep
)
add_broken_rule(
  transaction.snapshot_shows_waiting_writes transaction.qnt
  [[snapshot: contentInRange(contentAfterEntries(committedEntries(log)), shard)]]
  [[snapshot: contentInRange(contentAfterEntries(log.entries), shard)]]
  transaction_clients everyStepIsAGroupStep
)
add_broken_rule(
  transaction.old_leader_starts_transactions transaction.qnt
  [[snapshot: contentInRange(contentAfterEntries(committedEntries(log)), shard)]]
  [[snapshot: contentInRange(contentAfterEntries(log.entries.slice(0, 1)), shard)]]
  transaction_clients everyStepIsAGroupStep
)
add_broken_rule(
  transaction.check_ignores_waiting_writes transaction.qnt
  [[val newestContent = contentAfterEntries(log.entries)]]
  [[val newestContent = contentAfterEntries(committedEntries(log))]]
  transaction_clients everyStepIsAGroupStep
)
add_broken_rule(
  transaction.write_is_answered_too_early transaction.qnt
  [[logHasWriteOf(committedEntries(log), id)]]
  [[logHasWriteOf(log.entries, id)]]
  transaction_clients everyStepIsAGroupStep
)
add_broken_rule(
  transaction.transactions_survive_a_move transaction.qnt
  [[if (removedShards.contains(transaction.shard))
          { ...transaction, canStillWrite: false }
        else transaction]]
  [[transaction]]
  transaction_moves transactionsRunOnlyInTheirShard
)
add_broken_rule(
  transaction.transaction_starts_after_a_change transaction.qnt
  [[committedShards.filter(each => isShardInService(each)).oneOf()]]
  [[committedShards.oneOf()]]
  transaction_moves transactionsRunOnlyInTheirShard
)
add_broken_rule(
  transaction.shard_changes_twice_at_once transaction.qnt
  [[removedShards.forall(shard => isShardInService(shard)),]]
  ""
  transaction_shards shardsInLogFitTogether
)
add_broken_rule(
  transaction.shard_is_taken_over_twice transaction.qnt
  [[presentShards.forall(shard =>
      keysInRange(shard).intersect(keysInRange(newShard)) == Set())]]
  [[true]]
  transaction_moves everyStepIsAGroupStep
)
add_broken_rule(
  transaction.shard_comes_back_too_early transaction.qnt
  [[shardsAfterEntries(log.entries).union(shardsAfterEntries(committedEntries(log)))]]
  [[shardsAfterEntries(log.entries)]]
  transaction_moves everyStepIsAGroupStep
)
add_broken_rule(
  transaction.old_content_comes_back transaction.qnt
  [[{ rangesToDelete: Set(shard), valuesToPut: shardContent }]]
  [[{ rangesToDelete: Set(), valuesToPut: shardContent }]]
  transaction_splits everyStepIsAGroupStep
)
add_broken_rule(
  transaction.number_is_used_again transaction.qnt
  [[not(transactions.keys().contains(id)),]]
  ""
  transaction_clients everyStepIsAGroupStep
)
add_broken_rule(
  transaction.old_leader_goes_on transaction.qnt
  [[transaction.canStillWrite and itsLeaderStillLeads,]]
  [[transaction.canStillWrite,]]
  transaction_leaders newLeaderAbortsOldTransactions
)
add_broken_rule(
  transaction.split_loses_keys transaction.qnt
  [[Set(firstPart, secondPart)]]
  [[Set(firstPart)]]
  transaction_splits shardsInLogFitTogether
)
add_broken_rule(
  transaction.merge_loses_keys transaction.qnt
  [[Set(mergedShard)]]
  [[Set(first)]]
  transaction_shards shardsInLogFitTogether
)
add_broken_rule(
  transaction.split_changes_content transaction.qnt
  [[groupChangesShards(EMPTY_BATCH, Set(shard), Set(firstPart]]
  [[groupChangesShards(
        batchThatPuts(Map(shard.begin -> "moved")), Set(shard), Set(firstPart]]
  transaction_splits everyStepIsAGroupStep
)
add_broken_rule(
  transaction.entry_changes_after_its_shard_has_left transaction.qnt
  [[shardsAfterwards.exists(shard => rangeHasKey(shard, key))),]]
  [[true),]]
  transaction_levels shardsInLogFitTogether
)
add_broken_rule(
  transaction.client_asks_for_nothing transaction.qnt
  [[request != NO_REQUEST,]]
  ""
  transaction_splits everyStepIsAGroupStep
)

# Messages between groups.
add_broken_rule(
  messages.offer_holds_after_it_is_withdrawn messages.qnt
  [[groupActs(message.to, { ...oldGroup, openOffer: 0 }, Set(withdrawn)),]]
  [[groupActs(message.to, oldGroup, Set(withdrawn)),]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.group_withdraws_after_it_has_released messages.qnt
  [[if (wasReleasedForThis) Set(released)]]
  [[if (wasReleasedForThis) Set(released, withdrawn)]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.shard_moves_while_an_entry_is_wrong messages.qnt
  [[canOfferShard(oldGroup),]]
  [[servesShard(oldGroup) and oldGroup.previousGroup == 0,]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.shard_moves_again_too_early messages.qnt
  [[group.previousGroup == 0,
    allEntriesUpdated(group),]]
  [[allEntriesUpdated(group),]]
  messages_keys allPromisesHold
)
add_broken_rule(
  messages.group_accepts_twice messages.qnt
  [[newGroup.acceptedOffer == NO_ACCEPTED_OFFER,]]
  ""
  messages_keys allPromisesHold
)
add_broken_rule(
  messages.shard_arrives_twice messages.qnt
  [[all { waitsForThis, groupActs(message.to, withShard, Set()) }]]
  [[groupActs(message.to, withShard, Set())]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.old_withdrawal_counts messages.qnt
  [[all { waitsForThis, groupActs(message.to, withoutOffer, Set()) }]]
  [[groupActs(message.to, withoutOffer, Set())]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.old_request_changes_an_entry messages.qnt
  [[isTheSame or shardIsNewer or membersAreNewer,]]
  [[newEntry.shardVersion > 0,]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.request_does_not_say_the_version messages.qnt
  [[val membersAreNewer = oldEntry.shardVersion == newEntry.shardVersion and
      oldEntry.membersVersion < newEntry.membersVersion]]
  [[val membersAreNewer = oldEntry.shardVersion == newEntry.shardVersion]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.old_answer_counts messages.qnt
  [[newGroup.membersVersion == message.membersVersion,]]
  ""
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.old_all_entries_updated_counts messages.qnt
  [[oldGroup.shardVersion < message.shardVersion,]]
  [[oldGroup.shardVersion < message.shardVersion or oldGroup.releasedTo != NOT_RELEASED,]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.old_copy_deleted_counts messages.qnt
  [[val isForThisMove = newGroup.shardVersion == message.shardVersion]]
  [[val isForThisMove = hasShardContent(newGroup)]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.version_stays_as_it_is messages.qnt
  [[shardVersion: message.shardVersion + 1,]]
  [[shardVersion: message.shardVersion,]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.group_changes_after_it_has_accepted messages.qnt
  [[waitsForNoShard and shardIsSettled,]]
  [[shardIsSettled,]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.group_changes_while_an_entry_is_wrong messages.qnt
  [[val shardIsSettled = not(hasShardContent(group)) or canOfferShard(group)]]
  [[val shardIsSettled = not(hasShardContent(group)) or servesShard(group)]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.new_group_asks_only_once messages.qnt
  [[action groupRepeatsRequest(id: int): bool = groupActs(id, groups.get(id), Set())]]
  [[action groupRepeatsRequest(id: int): bool = all {
    groups.get(id).acceptedOffer == NO_ACCEPTED_OFFER,
    groupActs(id, groups.get(id), Set()),
  }]]
  messages_end everyMoveEnds
)
add_broken_rule(
  messages.old_group_says_only_once_that_it_has_released messages.qnt
  [[if (wasReleasedForThis) Set(released)]]
  [[if (wasReleasedForThis) Set()]]
  messages_end everyMoveEnds
)
add_broken_rule(
  messages.old_group_withdraws_only_once messages.qnt
  [[Set(released) else Set(withdrawn)),]]
  [[Set(released) else Set()),]]
  messages_end everyMoveEnds
)
add_broken_rule(
  messages.old_group_says_only_once_that_its_copy_is_deleted messages.qnt
  [[oldGroup.shardVersion < message.shardVersion,]]
  [[oldGroup.releasedTo != NOT_RELEASED, oldGroup.shardVersion < message.shardVersion,]]
  messages_end everyMoveEnds
)
add_broken_rule(
  messages.entry_is_confirmed_only_once messages.qnt
  [[isTheSame or shardIsNewer or]]
  [[shardIsNewer or]]
  messages_end everyMoveEnds
)

add_broken_rule(
  messages.simple_move_ends_too_early moves.qnt
  [[move.groupWithOldCopy != move.currentGroup,
    routeEntriesAreRight(move),]]
  [[move.groupWithOldCopy != move.currentGroup,]]
  tree_five everyStepIsAMoveStep
)
add_broken_rule(
  messages.simple_group_changes_during_a_move moves.qnt
  [[else move.nextGroup != group and move.groupWithOldCopy != group]]
  [[else move.groupWithOldCopy != group]]
  tree_five everyStepIsAMoveStep
)

# Messages that let a process join.
add_broken_rule(
  joining.process_accepts_twice joining.qnt
  [[isFree,
      processActs]]
  [[processActs]]
  joining_groups allPromisesHold
)
add_broken_rule(
  joining.invitation_holds_after_it_is_withdrawn joining.qnt
  [[groupActs(message.to, { ...group, openInvitation: 0 }, Set(release)),]]
  [[groupActs(message.to, group, Set(release)),]]
  joining_groups allPromisesHold
)
add_broken_rule(
  joining.group_releases_its_own_process joining.qnt
  [[not(invitationStillHolds) and not(isMember),]]
  [[not(invitationStillHolds),]]
  joining_groups allPromisesHold
)
add_broken_rule(
  joining.old_message_frees_a_process joining.qnt
  [[isForThisAnswer,]]
  [[process.acceptedInvitation != NO_ACCEPTED_INVITATION,]]
  joining_groups allPromisesHold
)
add_broken_rule(
  joining.process_answers_only_once joining.qnt
  [[action processRepeatsAnswer(id: int): bool = processActs(id, processes.get(id))]]
  [[action processRepeatsAnswer(id: int): bool =
    all { processes.get(id).answerCounter == 0, processActs(id, processes.get(id)) }]]
  joining_groups noProcessWaitsForever
)
add_broken_rule(
  joining.group_answers_only_once joining.qnt
  [[not(invitationStillHolds) and not(isMember),]]
  [[false,]]
  joining_groups noProcessWaitsForever
)

# The whole store, on the simple models.
add_broken_rule(
  kalanjiyam.transactions_survive_a_change kalanjiyam.qnt
  [[groups.set(groupId, storeAfterAbort(group, interruptedIds)),]]
  [[groups,]]
  promises_clients everyStepIsAStoreStep
)
add_broken_rule(
  kalanjiyam.transactions_survive_a_merge kalanjiyam.qnt
  [[owners.get(first).currentGroup, Set(first, second)),]]
  [[owners.get(first).currentGroup, Set(first)),]]
  promises_splits everyStepIsAStoreStep
)
add_broken_rule(
  kalanjiyam.transactions_survive_a_split kalanjiyam.qnt
  [[changeOwnersAndAbort(ownersAfterSplit(owners, shard, key),
      owners.get(shard).currentGroup, Set(shard)),]]
  [[changeOwnersAndAbort(ownersAfterSplit(owners, shard, key),
      owners.get(shard).currentGroup, Set()),]]
  promises_splits everyStepIsAStoreStep
)
add_broken_rule(
  kalanjiyam.old_group_writes_during_a_move kalanjiyam.qnt
  [[changeOwnersAndAbort(ownersAfterRelease(owners, shard, newGroup),
      owners.get(shard).currentGroup, Set(shard)),]]
  [[changeOwnersAndAbort(ownersAfterRelease(owners, shard, newGroup),
      owners.get(shard).currentGroup, Set()),]]
  promises_clients noTransactionUsesMovingShard
)
add_broken_rule(
  kalanjiyam.new_group_does_not_copy kalanjiyam.qnt
  [[groups.set(owner.nextGroup,
        groupAfterReceivingShard(newGroup, shard, shardContent)),]]
  [[groups,]]
  promises_clients everyStepIsAStoreStep
)
add_broken_rule(
  kalanjiyam.old_content_comes_back group.qnt
  [[{ rangesToDelete: Set(shard), valuesToPut: shardContent }]]
  [[{ rangesToDelete: Set(), valuesToPut: shardContent }]]
  promises_clients everyStepIsAStoreStep
)
add_broken_rule(
  kalanjiyam.old_group_starts_transactions kalanjiyam.qnt
  [[shardsInService(owners).filter(candidate => rangeHasKey(candidate, key)).oneOf()]]
  [[owners.keys().filter(candidate => rangeHasKey(candidate, key)).oneOf()]]
  promises_clients everyStepIsAStoreStep
)
add_broken_rule(
  kalanjiyam.two_groups_merge_their_shards owners.qnt
  [[first.end == second.begin,
    owners.get(first) == owners.get(second),]]
  [[first.end == second.begin,]]
  promises_splits everyStepIsAStoreStep
)
add_broken_rule(
  kalanjiyam.merge_skips_a_shard owners.qnt
  [[first.end == second.begin]]
  [[first.end <= second.begin]]
  promises_merges everyKeyIsInExactlyOneShard
)
add_broken_rule(
  kalanjiyam.step_moves_a_shard_on_its_way owners.qnt
  [[canReleaseShard(old, shard, newGroup) and]]
  [[true and]]
  promises_clients ownersStepCheckIsExact
)
add_broken_rule(
  kalanjiyam.step_splits_a_shard_on_its_way owners.qnt
  [[canSplitShard(old, shard, key) and new]]
  [[new]]
  promises_splits ownersStepCheckIsExact
)
add_broken_rule(
  kalanjiyam.committed_is_told_as_aborted kalanjiyam.qnt
  [[committedIds.contains(id)) Committed]]
  [[committedIds.contains(id)) Aborted]]
  promises_clients statusIsRight
)
add_broken_rule(
  kalanjiyam.group_answers_for_another_one kalanjiyam.qnt
  [[statusAnsweredBy(groupOfTransaction.get(id), id)]]
  [[statusAnsweredBy(1, id)]]
  promises_clients statusIsRight
)
add_broken_rule(
  kalanjiyam.request_changes_on_its_way kalanjiyam.qnt
  [[storeAfterRequest(group, id, request)]]
  [[storeAfterRequest(group, id, { ...request, watchedRanges: Set() })]]
  promises_clients requestsArriveAsSent
)
add_broken_rule(
  kalanjiyam.only_the_first_shard_arrives promises.qnt
  [[    keysInRange(ALL_KEYS).forall(key =>
      strongFair]]
  [[    Set(ALL_KEYS.begin).forall(key =>
      strongFair]]
  promises_answers everyClientGetsAnAnswer
)
add_broken_rule(
  kalanjiyam.group_never_commits kalanjiyam.qnt
  [[canCommit(group, id),]]
  [[canCommit(group, id) and false,]]
  promises_answers everyClientGetsAnAnswer
)
