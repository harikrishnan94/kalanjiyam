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
  elseif(proof MATCHES "^refinement_")
    set(proofs transaction_refinement.qnt)
  elseif(proof MATCHES "^tree_table_")
    set(proofs tree_refinement.qnt)
  else()
    string(REGEX REPLACE "_.*" "_promises.qnt" proofs ${proof})
  endif()
  add_promise_check(broken.${name} ${copy}/${proofs} ${proof} ${promise} violation)
  set(next_port ${next_port} PARENT_SCOPE)
endfunction()

# The store.
add_broken_rule(
  store.check_ignores_other_writes store.qnt
  [[rangeIsUnchanged(watched, snapshot, store.content))]]
  [[true)]]
  store_clients watchedRangesUnchangedAtCommit
)
add_broken_rule(
  store.check_ignores_a_part_of_a_range store.qnt
  [[rangeIsUnchanged(watched, snapshot, store.content))]]
  [[rangeIsUnchanged(singleKeyRange(watched.begin), snapshot, store.content))]]
  store_keys watchedRangesUnchangedAtCommit
)
add_broken_rule(
  store.aborted_transaction_writes store.qnt
  [[else storeAfterAbort(store, Set(id))]]
  [[else {
        ...storeAfterAbort(store, Set(id)),
        content: contentAfterBatch(store.content, request.batch),
      }]]
  store_clients transactionsWriteAllOrNothing
)
add_broken_rule(
  store.conflict_leaves_the_client_waiting store.qnt
  [[else storeAfterAbort(store, Set(id))]]
  [[else store]]
  store_clients everyTransactionHasOneStatus
)
add_broken_rule(
  store.transaction_leaves_its_range store.qnt
  [[usedRanges.forall(keyRange => rangeContains(allowedRange, keyRange))]]
  [[true]]
  store_keys watchedRangesUnchangedAtCommit
)
add_broken_rule(
  store.used_id_begins_again store.qnt
  [[statusIn(store, id) == NeverBegan]]
  [[statusIn(store, id) != Running]]
  store_clients everyTransactionHasOneStatus
)
add_broken_rule(
  store.commits_twice store.qnt
  [[runningTransactions: mapWithoutKey(store.runningTransactions, id),]]
  [[runningTransactions: store.runningTransactions,]]
  store_clients everyTransactionHasOneStatus
)
add_broken_rule(
  store.aborted_transaction_commits store.qnt
  [[runningIds.exclude(ids).mapBy(id => store.runningTransactions.get(id)),]]
  [[store.runningTransactions,]]
  store_clients everyTransactionHasOneStatus
)
add_broken_rule(
  store.reads_see_newer_writes store.qnt
  [[runningTransactions: mapWithoutKey(store.runningTransactions, id),]]
  [[runningTransactions: store.runningTransactions.keys().exclude(Set(id)).mapBy(other => {
          ...store.runningTransactions.get(other),
          snapshot: contentAfterBatch(snapshot, request.batch),
        }),]]
  store_clients readsShowOneMoment
)
add_broken_rule(
  store.committed_is_told_as_aborted store.qnt
  [[if (store.committedIds.contains(id)) Committed]]
  [[if (store.committedIds.contains(id)) Aborted]]
  store_clients everyTransactionHasOneStatus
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
  route.process_joins_two_groups members.qnt
  [[not(members.keys().contains(process))]]
  [[true]]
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
  tree_shards everyShardHasOneGroup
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
  route.split_does_nothing route.qnt
  [[groupChangesShards(id, Set(shard), { ...group, shards: newShards }),]]
  [[groupChangesShards(id, Set(shard), group),]]
  tree_table_shards everyStepIsAnOwnersStep
)
add_broken_rule(
  route.old_group_says_that_it_serves_the_shard search.qnt
  [[if (isReleased) Set(]]
  [[if (isReleased and not(isLeaf)) Set(]]
  tree_table_five everyAnswerIsRight
)
add_broken_rule(
  route.contract_forbids_a_release owners.qnt
  [[owners.get(shard).group != newGroup]]
  [[owners.get(shard).group < newGroup]]
  tree_table_five everyStepIsAnOwnersStep
)
add_broken_rule(
  route.contract_releases_a_shard_too_early moves.qnt
  [[isMoveFinished(move) and newGroup != move.currentGroup]]
  [[newGroup != move.currentGroup]]
  tree_table_five movesAllowTheSameSteps
)
# Each call of the contract really happens in the proof: if the contract forbids it, the
# proof notices it.
add_broken_rule(
  route.contract_forbids_a_receive owners.qnt
  [[owners.keys().contains(shard) and owners.get(shard).isOnItsWay]]
  [[false]]
  tree_table_five everyStepIsAnOwnersStep
)

add_broken_rule(
  route.contract_forbids_a_split owners.qnt
  [[shardsInService(owners).contains(shard) and shard.begin < key and key < shard.end]]
  [[false]]
  tree_table_shards everyStepIsAnOwnersStep
)

add_broken_rule(
  route.contract_forbids_a_merge owners.qnt
  [[first.end == second.begin,]]
  [[first.end < second.begin,]]
  tree_table_shards everyStepIsAnOwnersStep
)

add_broken_rule(
  route.contract_lets_a_caller_wait_too_long owners.qnt
  [[shardsInService(owners).filter(shard => rangeHasKey(shard, key))]]
  [[shardsInService(owners).filter(shard => shard.begin == key)]]
  tree_table_shards everyAnswerIsRight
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
  route.caller_gives_up_after_a_wrong_group search.qnt
  [[if (oneSurelyAnswers) afterAnswer else afterAnswer.union(afterWrongGroup)]]
  [[afterAnswer]]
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
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.entries_of_older_leaders_count raft.qnt
  [[group.get(p).term == group.get(leader).term,]]
  ""
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.leader_misses_entries raft.qnt
  [[voterTerm == candidateTerm and
        replicas.get(voter).log.length() <= replicas.get(candidate).log.length(),]]
  [[voterTerm == candidateTerm,]]
  raft_four looksLikeSimpleLog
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
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.two_leaders_have_the_same_term raft.qnt
  [[term: old.term + 1 }]]
  [[term: old.term }]]
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.any_process_adds_entries raft.qnt
  [[believesItIsLeader(leader),
      not(startsShardMove]]
  [[not(startsShardMove]]
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.late_message_removes_entries raft.qnt
  [[old.term == source.term and old.log.length() < count]]
  [[old.term == source.term]]
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.old_leader_changes_a_replica raft.qnt
  [[leaderIsNewer or getsMoreEntries,]]
  ""
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.process_leaves_before_entries_are_safe raft.qnt
  [[majorityHasEntries(newGroup, leader, durableCount(leader)),]]
  ""
  raft_joins looksLikeSimpleLog
)
add_broken_rule(
  raft.member_change_overtakes_entries raft.qnt
  [[majorityHasEntries(newGroup, leader, memberChangePosition),]]
  ""
  raft_joins membersStayDuringShardMove
)

add_broken_rule(
  raft.new_group_does_not_agree raft.qnt
  [[majorityHasEntries(newGroup, leader, memberChangePosition),
    majorityHasEntries(newGroup, leader, durableCount(leader)),]]
  ""
  raft_joins callerFindsTheLeader
)
add_broken_rule(
  raft.another_process_changes_the_group raft.qnt
  [[memberChangePosition != NO_MEMBER_CHANGE,
    isRealLeader(leader),]]
  [[memberChangePosition != NO_MEMBER_CHANGE,]]
  raft_joins looksLikeSimpleLog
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
  raft.entry_is_visible_before_it_is_durable raft.qnt
  [[visibleCount < durableCount(leader),]]
  [[visibleCount < replicas.get(leader).log.length(),]]
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.new_leader_hides_visible_entries raft.qnt
  [[visibleCount' = old.log.length(),]]
  [[visibleCount' = 0,]]
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.step_loses_durable_entries log.qnt
  [[{ ...log, entries: durableEntries(log), leaderTerm: log.leaderTerm + 1 }]]
  [[{ ...log, entries: visibleEntries(log), durableCount: log.visibleCount,
      leaderTerm: log.leaderTerm + 1 }]]
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.step_shows_waiting_entries log.qnt
  [[else { ...log, durableCount: count }]]
  [[else { ...log, durableCount: count, visibleCount: log.entries.length() }]]
  raft_four looksLikeSimpleLog
)
# The contract of the log: too strict, too weak, or wrong.
add_broken_rule(
  raft.contract_allows_one_durable_entry_at_a_time log.qnt
  [[log.durableCount <= count and count <= log.entries.length()]]
  [[log.durableCount <= count and count <= log.durableCount + 1 and
      count <= log.entries.length()]]
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.contract_keeps_entries_of_an_old_leader log.qnt
  [[if (term == log.leaderTerm) { ...log, entries: log.entries.append(newEntry) }]]
  [[if (term <= log.leaderTerm) { ...log, entries: log.entries.append(newEntry) }]]
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.contract_lets_nobody_read log.qnt
  [[bool = term == log.leaderTerm]]
  [[bool = term > log.leaderTerm]]
  raft_four leaderReadsVisibleEntries
)
add_broken_rule(
  raft.contract_lets_an_old_leader_read log.qnt
  [[bool = term == log.leaderTerm]]
  [[bool = term <= log.leaderTerm]]
  raft_four leaderReadsVisibleEntries
)
add_broken_rule(
  raft.contract_forgets_durable_entries log.qnt
  [[log.durableCount <= count and count <= log.entries.length()]]
  [[count <= log.entries.length()]]
  raft_four contractLosesNothing
)

add_broken_rule(
  raft.contract_hides_visible_entries log.qnt
  [[log.visibleCount <= count and count <= log.durableCount]]
  [[count <= log.durableCount]]
  raft_four contractLosesNothing
)

add_broken_rule(
  raft.contract_shows_waiting_entries log.qnt
  [[log.visibleCount <= count and count <= log.durableCount]]
  [[log.visibleCount <= count and count <= log.entries.length()]]
  raft_four contractLosesNothing
)

add_broken_rule(
  raft.contract_lets_the_first_leader_show_nothing log.qnt
  [[log.visibleCount <= count and count <= log.durableCount]]
  [[log.visibleCount <= count and count <= log.durableCount and
      (log.leaderTerm > 1 or count == 0)]]
  raft_four looksLikeSimpleLog
)

add_broken_rule(
  raft.contract_shows_entries_too_early log.qnt
  [[log.entries.slice(0, log.visibleCount)]]
  [[log.entries.slice(0, log.durableCount)]]
  raft_four leaderReadsVisibleEntries
)
add_broken_rule(
  raft.entry_gets_another_place raft.qnt
  [[log: replica.log.append(entry) }),]]
  [[log: [entry].concat(replica.log) }),]]
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.leader_trusts_any_process raft.qnt
  [[majoritiesWith(process).map(majority => leaderKnownBy(majority)).flatten()]]
  [[majoritiesWith(process).map(majority => leaderKnownBy(majority)).flatten()
        .union(Set(process))]]
  raft_four leaderReadsVisibleEntries
)
add_broken_rule(
  raft.new_leader_does_nothing raft.qnt
  [[if (majority.contains(p)) newReplica else replicas.get(p)),]]
  [[replicas.get(p)),]]
  raft_four looksLikeSimpleLog
)
add_broken_rule(
  raft.append_does_nothing raft.qnt
  [[replicas' = replicas.set(leader, { ...replica, log: replica.log.append(entry) }),]]
  [[replicas' = replicas,]]
  raft_four looksLikeSimpleLog
)

# Transactions of a group.
add_broken_rule(
  transaction.write_does_not_end_the_transaction transaction.qnt
  [[requestStaysInRange(request, transaction.shard),
      transactions' = transactions.set(id, { ...transaction, canStillWrite: false }),]]
  [[requestStaysInRange(request, transaction.shard),
      transactions' = transactions,]]
  transaction_clients commitsHaveNoConflict
)
add_broken_rule(
  transaction.message_that_comes_twice_writes_twice transaction.qnt
  [[transaction.canStillWrite,
      requestStaysInRange(request, transaction.shard),]]
  [[or {
        transaction.canStillWrite,
        log.entries.length() < 5 and request.watchedRanges == Set() and
          log.entries.indices().exists(i => log.entries[i].transactionId == id and
            log.entries[i].batch == request.batch),
      },
      requestStaysInRange(request, transaction.shard),]]
  transaction_clients committedWritesNeverGetLost
)
add_broken_rule(
  transaction.another_leader_takes_the_write transaction.qnt
  [[logAfterAppend(log, transaction.leaderTerm, writeEntry)]]
  [[logAfterAppend(log, log.leaderTerm, writeEntry)]]
  transaction_clients abortedTransactionsNeverCommit
)
add_broken_rule(
  transaction.snapshot_shows_waiting_writes transaction.qnt
  [[snapshot: contentInRange(contentAfterEntries(visibleEntries(log)), shard)]]
  [[snapshot: contentInRange(contentAfterEntries(log.entries), shard)]]
  transaction_clients uncommittedWritesAreInvisible
)
add_broken_rule(
  transaction.snapshot_shows_durable_writes_too_early transaction.qnt
  [[snapshot: contentInRange(contentAfterEntries(visibleEntries(log)), shard)]]
  [[snapshot: contentInRange(contentAfterEntries(durableEntries(log)), shard)]]
  transaction_clients uncommittedWritesAreInvisible
)
add_broken_rule(
  transaction.old_leader_starts_transactions transaction.qnt
  [[snapshot: contentInRange(contentAfterEntries(visibleEntries(log)), shard)]]
  [[snapshot: contentInRange(contentAfterEntries(log.entries.slice(0, 1)), shard)]]
  transaction_clients newTransactionsSeeCommittedWrites
)
add_broken_rule(
  transaction.check_ignores_waiting_writes transaction.qnt
  [[val newestContent = contentAfterEntries(log.entries)]]
  [[val newestContent = contentAfterEntries(visibleEntries(log))]]
  transaction_clients commitsHaveNoConflict
)
add_broken_rule(
  transaction.write_is_answered_too_early transaction.qnt
  [[logHasWriteOf(visibleEntries(log), id)]]
  [[logHasWriteOf(log.entries, id)]]
  transaction_clients durableThenVisibleThenAnswered
)
add_broken_rule(
  transaction.durable_write_is_answered_before_it_is_visible transaction.qnt
  [[logHasWriteOf(visibleEntries(log), id)]]
  [[logHasWriteOf(durableEntries(log), id)]]
  transaction_clients durableThenVisibleThenAnswered
)
add_broken_rule(
  transaction.write_is_visible_before_it_is_durable log.qnt
  [[log.visibleCount <= count and count <= log.durableCount]]
  [[log.visibleCount <= count and count <= log.entries.length()]]
  transaction_clients durableThenVisibleThenAnswered
)
add_broken_rule(
  transaction.new_leader_loses_durable_writes log.qnt
  [[{ ...log, entries: durableEntries(log), leaderTerm: log.leaderTerm + 1 }]]
  [[{
      entries: visibleEntries(log), durableCount: log.visibleCount,
      visibleCount: log.visibleCount, leaderTerm: log.leaderTerm + 1,
    }]]
  transaction_clients durableWritesSurviveTheLeader
)
add_broken_rule(
  transaction.new_leader_forgets_what_nobody_noticed transaction.qnt
  [[log' = logAfterLeaderChange(log),]]
  [[log' = logAfterLeaderChange({ ...log, durableCount: log.visibleCount }),]]
  transaction_clients durableWritesSurviveTheLeader
)
add_broken_rule(
  transaction.new_leader_replaces_what_nobody_noticed transaction.qnt
  [[log' = logAfterLeaderChange(log),]]
  [[log' =
      if (log.durableCount == log.visibleCount + 1) {
        ...logAfterLeaderChange(log),
        entries: visibleEntries(log).append({
          transactionId: NO_TRANSACTION, batch: EMPTY_BATCH,
          shardsRemoved: Set(), shardsAdded: Set(),
        }),
      } else logAfterLeaderChange(log),]]
  transaction_clients durableWritesSurviveTheLeader
)
add_broken_rule(
  transaction.snapshot_misses_keys_that_a_waiting_write_deletes transaction.qnt
  [[snapshot: contentInRange(contentAfterEntries(visibleEntries(log)), shard)]]
  [[snapshot: {
          val now = contentInRange(contentAfterEntries(visibleEntries(log)), shard)
          val later = contentAfterEntries(log.entries)
          now.keys().intersect(later.keys()).mapBy(key => now.get(key))
        }]]
  transaction_clients newTransactionsSeeCommittedWrites
)
add_broken_rule(
  transaction.new_leader_loses_all_writes log.qnt
  [[{ ...log, entries: durableEntries(log), leaderTerm: log.leaderTerm + 1 }]]
  [[{ ...newLog(log.entries.slice(0, 1)), leaderTerm: log.leaderTerm + 1 }]]
  transaction_clients committedWritesNeverGetLost
)
add_broken_rule(
  transaction.durable_write_is_told_as_aborted transaction.qnt
  [[logHasWriteOf(log.entries, id),
        transaction.canStillWrite and itsLeaderStillLeads,]]
  [[transaction.canStillWrite and itsLeaderStillLeads,]]
  transaction_clients durableWritesSurviveTheLeader
)
add_broken_rule(
  transaction.write_changes_on_its_way transaction.qnt
  [[transactionId: id, batch: request.batch,]]
  [[transactionId: id, batch: EMPTY_BATCH,]]
  transaction_clients committedWritesNeverGetLost
)
add_broken_rule(
  transaction.number_is_used_again transaction.qnt
  [[not(transactions.keys().contains(id)),]]
  ""
  transaction_clients abortedTransactionsNeverCommit
)

# A real group that does something that the simple group cannot do.
add_broken_rule(
  transaction.write_leaves_its_shard transaction.qnt
  [[requestStaysInRange(request, transaction.shard),]]
  ""
  refinement_splits finishedCallsAreAllowed
)
add_broken_rule(
  transaction.transactions_survive_a_move transaction.qnt
  [[if (removedShards.contains(transaction.shard))
          { ...transaction, canStillWrite: false }
        else transaction]]
  [[transaction]]
  refinement_moves looksLikeSimpleGroup
)
add_broken_rule(
  transaction.transaction_starts_after_a_change transaction.qnt
  [[isShardInService(shard),
    transactions' = transactions.put]]
  [[shardsAfterEntries(visibleEntries(log)).contains(shard),
    transactions' = transactions.put]]
  refinement_moves looksLikeSimpleGroup
)
add_broken_rule(
  transaction.shard_changes_twice_at_once transaction.qnt
  [[removedShards.forall(shard => isShardInService(shard)),]]
  ""
  refinement_shards finishedCallsAreAllowed
)
add_broken_rule(
  transaction.shard_is_taken_over_twice transaction.qnt
  [[presentShards.forall(shard =>
      keysInRange(shard).intersect(keysInRange(newShard)) == Set())]]
  [[true]]
  refinement_moves finishedCallsAreAllowed
)
add_broken_rule(
  transaction.shard_comes_back_too_early transaction.qnt
  [[shardsAfterEntries(log.entries).union(shardsAfterEntries(visibleEntries(log)))]]
  [[shardsAfterEntries(log.entries)]]
  refinement_moves looksLikeSimpleGroup
)
add_broken_rule(
  transaction.old_content_comes_back transaction.qnt
  [[{ rangesToDelete: Set(shard), valuesToPut: shardContent }]]
  [[{ rangesToDelete: Set(), valuesToPut: shardContent }]]
  refinement_splits looksLikeSimpleGroup
)
add_broken_rule(
  transaction.old_leader_goes_on transaction.qnt
  [[transaction.canStillWrite and itsLeaderStillLeads,]]
  [[transaction.canStillWrite,]]
  refinement_leaders runningTransactionsCanStillCommit
)
add_broken_rule(
  transaction.split_loses_keys transaction.qnt
  [[Set(firstPart, secondPart)]]
  [[Set(firstPart)]]
  refinement_splits looksLikeSimpleGroup
)
add_broken_rule(
  transaction.merge_loses_keys transaction.qnt
  [[Set(mergedShard)]]
  [[Set(first)]]
  refinement_shards looksLikeSimpleGroup
)
add_broken_rule(
  transaction.split_changes_content transaction.qnt
  [[groupChangesShards(EMPTY_BATCH, Set(shard), Set(firstPart]]
  [[groupChangesShards(
        batchThatPuts(Map(shard.begin -> "moved")), Set(shard), Set(firstPart]]
  refinement_splits looksLikeSimpleGroup
)
add_broken_rule(
  transaction.entry_changes_after_its_shard_has_left transaction.qnt
  [[shardsAfterwards.exists(shard => rangeHasKey(shard, key))),]]
  [[true),]]
  refinement_levels finishedCallsAreAllowed
)
add_broken_rule(
  transaction.split_gives_two_shards_the_same_key transaction.qnt
  [[Set(firstPart, secondPart)]]
  [[Set(firstPart, shard)]]
  refinement_splits looksLikeSimpleGroup
)
add_broken_rule(
  transaction.split_makes_no_new_shard transaction.qnt
  [[Set(firstPart, secondPart)]]
  [[Set(shard)]]
  refinement_splits looksLikeSimpleGroup
)
add_broken_rule(
  transaction.refused_write_leaves_the_client_waiting transaction.qnt
  [[requestStaysInRange(request, transaction.shard),
      transactions' = transactions.set(id, { ...transaction, canStillWrite: false }),]]
  [[requestStaysInRange(request, transaction.shard),
      transactions' = transactions.set(id,
        { ...transaction, canStillWrite: not(watchedRangesAreUnchanged) }),]]
  refinement_leaders runningTransactionsCanStillCommit
)
add_broken_rule(
  transaction.new_level_gets_no_entry_above transaction.qnt
  [[mergeMaps(entriesInNewShard, newEntriesAbove)]]
  [[entriesInNewShard]]
  refinement_levels looksLikeSimpleGroup
)
add_broken_rule(
  transaction.removed_level_leaves_no_entry_above transaction.qnt
  [[groupChangesShards(batchThatPuts(newEntriesAbove), Set(shard), Set())]]
  [[groupChangesShards(EMPTY_BATCH, Set(shard), Set())]]
  refinement_splits looksLikeSimpleGroup
)
add_broken_rule(
  transaction.release_deletes_the_content transaction.qnt
  [[groupChangesShards(EMPTY_BATCH, Set(shard), Set())]]
  [[groupChangesShards(batchThatDeletes(Set(shard)), Set(shard), Set())]]
  refinement_leaders releasedContentStays
)
add_broken_rule(
  transaction.write_loses_a_key transaction.qnt
  [[transactionId: id, batch: request.batch,]]
  [[transactionId: id,
      batch: {
        ...request.batch,
        valuesToPut: request.batch.valuesToPut.keys()
          .filter(key => key == transaction.shard.begin)
          .mapBy(key => request.batch.valuesToPut.get(key)),
      },]]
  refinement_splits looksLikeSimpleGroup
)
add_broken_rule(
  transaction.check_ignores_a_part_of_a_range transaction.qnt
  [[rangeIsUnchanged(watchedRange, transaction.snapshot, newestContent))]]
  [[rangeIsUnchanged(
        singleKeyRange(watchedRange.begin), transaction.snapshot, newestContent))]]
  refinement_splits looksLikeSimpleGroup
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
  [[stillWantsToMove and canOfferShard(oldGroup)]]
  [[stillWantsToMove and servesShard(oldGroup) and oldGroup.previousGroup == 0]]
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
  messages.entry_is_confirmed_but_not_changed messages.qnt
  [[routeEntries' = routeEntries.set(key, newEntry),]]
  [[routeEntries' = routeEntries.set(key, oldEntry),]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.one_message_updates_all_entries messages.qnt
  [[routeEntries' = routeEntries.set(key, newEntry),]]
  [[routeEntries' = routeEntries.keys().mapBy(_ => newEntry),]]
  messages_keys looksLikeSimpleMove
)

add_broken_rule(
  messages.group_releases_a_shard_that_it_wants_to_keep messages.qnt
  [[stillWantsToMove and canOfferShard(oldGroup)]]
  [[canOfferShard(oldGroup)]]
  messages_moves looksLikeSimpleMove
)

add_broken_rule(
  messages.old_group_says_released_but_still_serves messages.qnt
  [[{ ...oldGroup, releasedTo: receiver, openOffer: 0 },]]
  [[{ ...oldGroup, openOffer: 0 },]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.released_version_is_wrong messages.qnt
  [[answerNumber: message.answerNumber, shardVersion: oldGroup.shardVersion })]]
  [[answerNumber: message.answerNumber, shardVersion: oldGroup.shardVersion + 1 })]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.released_shard_still_changes messages.qnt
  [[servesShard(group),
      group.previousGroup == 0,
      group.shardVersion]]
  [[hasShardContent(group),
      group.previousGroup == 0,
      group.shardVersion]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.members_stay_as_they_are messages.qnt
  [[membersVersion: group.membersVersion + 1,]]
  [[membersVersion: group.membersVersion,]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.old_copy_is_not_deleted messages.qnt
  [[{ ...oldGroup, shardVersion: 0, releasedTo: NOT_RELEASED,
      keysWithUpdatedEntry: Set() }]]
  [[{ ...oldGroup, keysWithUpdatedEntry: Set() }]]
  messages_moves allPromisesHold
)

# The contract of a move. messages_promises.qnt compares it with the real groups.
add_broken_rule(
  messages.simple_release_is_too_strict moves.qnt
  [[isMoveFinished(move) and newGroup != move.currentGroup]]
  [[isMoveFinished(move) and newGroup > move.currentGroup]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.simple_move_forbids_a_receive moves.qnt
  [[pure def moveAllowsReceive(move: ShardMove[p]): bool =
    move.currentGroup != move.nextGroup]]
  [[pure def moveAllowsReceive(move: ShardMove[p]): bool =
    move.currentGroup < 0]]
  messages_moves looksLikeSimpleMove
)

add_broken_rule(
  messages.simple_move_forbids_an_entry_update moves.qnt
  [[pure def moveAllowsRouteUpdate(move: ShardMove[p]): bool =
    move.currentGroup == move.nextGroup]]
  [[pure def moveAllowsRouteUpdate(move: ShardMove[p]): bool =
    move.currentGroup < 0]]
  messages_moves looksLikeSimpleMove
)

add_broken_rule(
  messages.simple_move_forbids_to_delete_the_copy moves.qnt
  [[move.groupWithOldCopy != move.currentGroup,
    routeEntriesAreRight(move),]]
  [[move.groupWithOldCopy < 0,
    routeEntriesAreRight(move),]]
  messages_moves looksLikeSimpleMove
)

add_broken_rule(
  messages.simple_move_forbids_a_member_change moves.qnt
  [[if (move.currentGroup == group) isMoveFinished(move) and routeEntriesAreRight(move)]]
  [[if (move.currentGroup == group) false]]
  messages_moves looksLikeSimpleMove
)

add_broken_rule(
  messages.simple_old_copy_goes_away_too_early moves.qnt
  [[currentGroup: move.nextGroup, groupWithOldCopy: move.currentGroup }]]
  [[currentGroup: move.nextGroup, groupWithOldCopy: move.nextGroup }]]
  messages_moves allPromisesHold
)
add_broken_rule(
  messages.simple_old_group_names_the_wrong_group moves.qnt
  [[ShardWentTo(move.nextGroup)]]
  [[ShardWentTo(move.currentGroup)]]
  messages_moves allPromisesHold
)
add_broken_rule(
  route.higher_shard_answers_from_its_old_copy search.qnt
  [[if (isReleased) Set(]]
  [[if (isReleased and isLeaf) Set(]]
  tree_table_levels everyAnswerIsRight
)

add_broken_rule(
  route.old_group_names_the_wrong_level search.qnt
  [[level: shard.level, processes: group.releasedShards]]
  [[level: 0, processes: group.releasedShards]]
  tree_table_levels everyAnswerIsRight
)

add_broken_rule(
  route.contract_updates_entries_at_any_time moves.qnt
  [[pure def moveAllowsRouteUpdate(move: ShardMove[p]): bool =
    move.currentGroup == move.nextGroup]]
  [[pure def moveAllowsRouteUpdate(move: ShardMove[p]): bool =
    move.currentGroup > 0]]
  tree_table_five movesAllowTheSameSteps
)

add_broken_rule(
  route.contract_releases_a_shard_to_its_own_group moves.qnt
  [[isMoveFinished(move) and newGroup != move.currentGroup]]
  [[isMoveFinished(move)]]
  tree_table_five movesAllowTheSameSteps
)

# Here, BEFORE is too weak. The real groups do less, so only the proof of the tree notices
# it.
add_broken_rule(
  messages.simple_move_ends_too_early moves.qnt
  [[move.groupWithOldCopy != move.currentGroup,
    routeEntriesAreRight(move),]]
  [[move.groupWithOldCopy != move.currentGroup,]]
  tree_table_five movesAllowTheSameSteps
)
add_broken_rule(
  messages.simple_group_changes_during_a_move moves.qnt
  [[else move.nextGroup != group and move.groupWithOldCopy != group]]
  [[else move.groupWithOldCopy != group]]
  tree_table_five movesAllowTheSameSteps
)

# Messages that let a process join.
add_broken_rule(
  joining.process_accepts_twice joining.qnt
  [[isFree,
      processActs]]
  [[processActs]]
  joining_groups processIsInAtMostOneGroup
)
add_broken_rule(
  joining.process_changes_its_answer joining.qnt
  [[val isFree = process.acceptedInvitation == NO_ACCEPTED_INVITATION]]
  [[val isFree = process.acceptedInvitation == NO_ACCEPTED_INVITATION or
      process.acceptedInvitation.group == message.from]]
  joining_again processIsInAtMostOneGroup
)
add_broken_rule(
  joining.invitation_holds_after_it_is_withdrawn joining.qnt
  [[groupActs(message.to, { ...group, openInvitation: 0 }, Set(release)),]]
  [[groupActs(message.to, group, Set(release)),]]
  joining_groups processIsInAtMostOneGroup
)
add_broken_rule(
  joining.group_releases_its_own_process joining.qnt
  [[not(invitationStillHolds) and not(isMember),]]
  [[not(invitationStillHolds),]]
  joining_groups processIsInAtMostOneGroup
)
add_broken_rule(
  joining.old_message_frees_a_process joining.qnt
  [[isForThisAnswer,]]
  [[process.acceptedInvitation != NO_ACCEPTED_INVITATION,]]
  joining_groups processIsInAtMostOneGroup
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
add_broken_rule(
  joining.group_never_gets_an_answer joining.qnt
  [[| AcceptInvitation(m) => groupReceivesAcceptance(m, groupAgrees)]]
  [[| AcceptInvitation(m) => groupActs(m.to, groups.get(m.to), Set())]]
  joining_groups noProcessWaitsForever
)
add_broken_rule(
  joining.group_adds_a_process_without_an_invitation joining.qnt
  [[invitationStillHolds,
        groupAgrees,]]
  [[groupAgrees,]]
  joining_groups looksLikeSimpleMembers
)
add_broken_rule(
  joining.answer_goes_to_another_group joining.qnt
  [[| AcceptInvitation(m) => groupReceivesAcceptance(m, groupAgrees)]]
  [[| AcceptInvitation(m) => groupReceivesAcceptance({ ...m, to: 1 }, groupAgrees)]]
  joining_groups looksLikeSimpleMembers
)
add_broken_rule(
  joining.group_adds_a_process_twice joining.qnt
  [[val withProcess = { ...group, openInvitation: 0,]]
  [[val withProcess = { ...group,]]
  joining_groups finishedCallsAreAllowed
)
add_broken_rule(
  joining.group_forgets_the_new_process joining.qnt
  [[members: group.members.put(message.process, message.answerNumber) }]]
  [[members: group.members }]]
  joining_groups looksLikeSimpleMembers
)
add_broken_rule(
  joining.process_stays_after_it_was_removed joining.qnt
  [[val withoutProcess = { ...group, members: remaining.mapBy(p => group.members.get(p)) }]]
  [[val withoutProcess = group]]
  joining_groups looksLikeSimpleMembers
)
add_broken_rule(
  joining.group_removes_all_its_processes joining.qnt
  [[group.members.keys().exclude(Set(process))]]
  [[Set()]]
  joining_processes looksLikeSimpleMembers
)
# The contract. If a process can join a second group, the proofs here do not notice it,
# but the tree does: see route.process_joins_two_groups. If a process can leave a group
# that it is not in, no proof notices it, because nobody asks for this.
add_broken_rule(
  joining.simple_process_can_never_join members.qnt
  [[not(members.keys().contains(process))]]
  [[false]]
  joining_groups finishedCallsAreAllowed
)
add_broken_rule(
  joining.simple_process_can_never_leave members.qnt
  [[membersOf(members, group).contains(process)]]
  [[false]]
  joining_groups finishedCallsAreAllowed
)
add_broken_rule(
  joining.simple_process_joins_nothing members.qnt
  [[else members.put(process, group)]]
  [[else members]]
  joining_groups looksLikeSimpleMembers
)
add_broken_rule(
  joining.simple_process_stays_after_it_leaves members.qnt
  [[else mapWithoutKey(members, process)]]
  [[else members]]
  joining_groups looksLikeSimpleMembers
)
add_broken_rule(
  joining.simple_group_has_processes_of_others members.qnt
  [[members.get(process) == group]]
  [[members.get(process) >= group]]
  joining_groups looksLikeSimpleMembers
)

# The whole store, on the simple models.
add_broken_rule(
  kalanjiyam.transactions_survive_a_change group.qnt
  [[store: storeAfterAbort(group.store, interruptedIds),]]
  [[store: group.store,]]
  promises_clients looksLikeOneStore
)
add_broken_rule(
  kalanjiyam.merged_shard_stays group.qnt
  [[groupAfterShardChange(group, Set(first, second),]]
  [[groupAfterShardChange(group, Set(first),]]
  promises_splits groupsHaveTheirShards
)
add_broken_rule(
  kalanjiyam.split_loses_keys group.qnt
  [[Set({ begin: shard.begin, end: key }, { begin: key, end: shard.end }))]]
  [[Set({ begin: shard.begin, end: key }))]]
  promises_splits groupsHaveTheirShards
)
add_broken_rule(
  kalanjiyam.old_group_writes_during_a_move kalanjiyam.qnt
  [[groups' = groups.set(groupId, groupAfterRelease(group, shard)),]]
  [[groups' = groups,]]
  promises_clients looksLikeOneStore
)
add_broken_rule(
  kalanjiyam.new_group_does_not_copy kalanjiyam.qnt
  [[groupAfterReceive(group, shard, contentOnItsWay.get(shard))]]
  [[groupAfterReceive(group, shard, Map())]]
  promises_clients looksLikeOneStore
)
add_broken_rule(
  kalanjiyam.old_content_comes_back group.qnt
  [[groupAfterShardChange(group, Set(shard), Set()), batchThatDeletes(Set(shard)))]]
  [[groupAfterShardChange(group, Set(shard), Set()), EMPTY_BATCH)]]
  promises_clients looksLikeOneStore
)
add_broken_rule(
  kalanjiyam.old_group_starts_transactions owners.qnt
  [[shardsInService(owners).filter(shard => rangeHasKey(shard, key))]]
  [[owners.keys().filter(shard => rangeHasKey(shard, key))]]
  promises_clients statusIsRight
)
add_broken_rule(
  kalanjiyam.used_id_begins_again kalanjiyam.qnt
  [[not(groupOfTransaction.keys().contains(id)),
]]
  [[]]
  promises_splits looksLikeOneStore
)
add_broken_rule(
  kalanjiyam.two_groups_merge_their_shards owners.qnt
  [[first.end == second.begin,
    owners.get(first).group == owners.get(second).group,]]
  [[first.end == second.begin,]]
  promises_splits groupsHaveTheirShards
)
add_broken_rule(
  kalanjiyam.merge_skips_a_shard owners.qnt
  [[first.end == second.begin]]
  [[first.end <= second.begin]]
  promises_merges looksLikeOneStore
)
add_broken_rule(
  kalanjiyam.step_moves_a_shard_on_its_way owners.qnt
  [[shardsInService(owners).contains(shard) and owners.get(shard).group != newGroup]]
  [[owners.get(shard).group != newGroup]]
  promises_clients looksLikeOneStore
)
add_broken_rule(
  kalanjiyam.step_splits_a_shard_on_its_way owners.qnt
  [[shardsInService(owners).contains(shard) and shard.begin < key]]
  [[owners.keys().contains(shard) and shard.begin < key]]
  promises_splits groupsHaveTheirShards
)
add_broken_rule(
  kalanjiyam.step_merges_a_shard_on_its_way owners.qnt
  [[Set(first, second).subseteq(shardsInService(owners)),]]
  [[Set(first, second).subseteq(owners.keys()),]]
  promises_splits groupsHaveTheirShards
)
add_broken_rule(
  kalanjiyam.group_answers_for_another_one kalanjiyam.qnt
  [[statusIn(groups.get(groupOfTransaction.get(id)).store, id)]]
  [[statusIn(groups.get(1).store, id)]]
  promises_clients statusIsRight
)
add_broken_rule(
  kalanjiyam.request_changes_on_its_way kalanjiyam.qnt
  [[groupAfterCommit(group, id, request)]]
  [[groupAfterCommit(group, id, { ...request, watchedRanges: Set() })]]
  promises_clients looksLikeOneStore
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
  [[canCommit(group.store, id, request),]]
  [[canCommit(group.store, id, request) and false,]]
  promises_answers everyClientGetsAnAnswer
)
