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
  [[store.content.within(r) == t.seen.within(r))]]
  [[true)]]
  store_clients stillTrue
)
add_broken_rule(
  store.watched_ranges_get_lost store.qnt
  [[{ ...t, asked: request }]]
  [[{ ...t, asked: { ...request, watched: Set() } }]]
  store_clients stillTrue
)
add_broken_rule(
  store.transaction_leaves_its_range store.qnt
  [[scope.includes(r))]]
  [[true)]]
  store_keys stillTrue
)
add_broken_rule(
  store.commits_without_a_request store.qnt
  [[t.asked != NOTHING and
      t.asked.watched]]
  [[t.asked.watched]]
  store_clients oneStatus
)
add_broken_rule(
  store.commits_twice store.qnt
  [[running: store.endIn(Set(id)),]]
  [[running: store.running,]]
  store_clients oneStatus
)
add_broken_rule(
  store.aborted_transaction_commits store.qnt
  [[running: store.endIn(ids), aborted]]
  [[running: store.running, aborted]]
  store_clients oneStatus
)
add_broken_rule(
  store.step_commits_after_a_conflict store.qnt
  [[old.canCommit(id) and new == old.commit(id)]]
  [[new == old.commit(id)]]
  store_clients isStepIsRight
)
add_broken_rule(
  store.step_changes_a_request store.qnt
  [[old.canAsk(id, new.running.get(id).asked),]]
  [[true,]]
  store_clients isStepIsRight
)
add_broken_rule(
  store.step_starts_again store.qnt
  [[not(old.committed.union(old.aborted).contains(id)),]]
  [[true,]]
  store_clients isStepIsRight
)

# Finding a key, for groups that are only sets of processes.
add_broken_rule(
  route.group_does_not_wait_for_entries route.qnt
  [[isRouted(s, g) and oldGroups(s) == Set())]]
  [[oldGroups(s) == Set())]]
  tree_five keyIsFound
)
add_broken_rule(
  route.group_changes_while_another_keeps_its_shard route.qnt
  [[isRouted(s, g) and oldGroups(s) == Set())]]
  [[isRouted(s, g))]]
  tree_all keyIsFound
)
add_broken_rule(
  route.process_joins_two_groups route.qnt
  [[groups.keys().forall(other =>
        not(groups.get(other).processes.contains(process))),]]
  [[not(group.processes.contains(process)),]]
  tree_processes oneOwner
)
add_broken_rule(
  route.process_leaves_during_a_move route.qnt
  [[isQuiet(g) and
      groups.servedBy(g)]]
  [[groups.servedBy(g)]]
  tree_all keyIsFound
)
add_broken_rule(
  route.old_group_forgets_too_early route.qnt
  [[canForget(shard, old),]]
  ""
  tree_shards keyIsFound
)
add_broken_rule(
  route.shard_moves_again_too_early route.qnt
  [[canChange(s) and not(isRoot(s))]]
  [[not(isRoot(s))]]
  tree_shards waitIsNeeded
)
add_broken_rule(
  route.two_groups_merge_their_shards route.qnt
  [[groupOf(first) == groupOf(second),]]
  ""
  tree_shards oneOwner
)
add_broken_rule(
  route.merge_skips_a_shard route.qnt
  [[first.range.end == second.range.begin]]
  [[first.range.end <= second.range.begin]]
  tree_table_shards actsLikeTheTable
)
add_broken_rule(
  route.groups_wait_for_each_other route.qnt
  [[groups.arrivingAt(new).contains(shard),]]
  [[groups.arrivingAt(new).contains(shard), groups.get(new).leaving == Map(),]]
  tree_ends movesEnd
)
add_broken_rule(
  route.entries_stay_wrong tree_promises.qnt
  [[all { shards.contains(shard), updateRoute(shard, key) },]]
  ""
  tree_ends groupSettles
)
add_broken_rule(
  route.level_is_added_twice route.qnt
  [[filter(s => s.level > shard.level
      and groups.get(g).shards.get(s).get(key).level < shard.level)]]
  [[filter(s => s.level > shard.level)]]
  tree_levels oneOwner
)
add_broken_rule(
  route.another_group_adds_a_level route.qnt
  [[groups.keys().filter(g => covered.forall(k => above(g, k) != Set()))]]
  [[groups.keys()]]
  tree_levels keyIsFound
)
add_broken_rule(
  route.another_group_removes_a_level route.qnt
  [[groups.servedBy(groupOf(shard)).exists(s => isAbove(s, k))),]]
  [[true),]]
  tree_levels keyIsFound
)
add_broken_rule(
  route.level_is_removed_for_one_of_its_keys route.qnt
  [[shard.range.keysIn().forall(k =>
        groups.servedBy]]
  [[shard.range.keysIn().exists(k =>
        groups.servedBy]]
  tree_deep keyIsFound
)
add_broken_rule(
  route.level_is_added_to_a_shard_on_its_way route.qnt
  [[def above(g, key) = groups.servedBy(g)]]
  [[def above(g, key) = shardsOf(g)]]
  tree_deep keyIsFound
)
add_broken_rule(
  route.level_is_removed_from_a_shard_on_its_way route.qnt
  [[groups.servedBy(groupOf(shard)).exists(s => isAbove(s, k))),]]
  [[group.shards.keys().exists(s => isAbove(s, k))),]]
  tree_deep keyIsFound
)
add_broken_rule(
  route.request_does_not_say_the_level route.qnt
  [[.filter(s => s.level <= level)]]
  [[.fold(Set(), (lowest, s) =>
        if (lowest.exists(l => l.level < s.level)) lowest else Set(s))]]
  tree_processes keyIsFound
)
add_broken_rule(
  route.old_group_says_nothing route.qnt
  [[current.get(g).shards.keys().union(current.arrivingAt(g)).withKey(key)]]
  [[current.servedBy(g).union(current.arrivingAt(g)).withKey(key)]]
  tree_shards keyIsFound
)
add_broken_rule(
  route.new_group_says_nothing route.qnt
  [[current.get(g).shards.keys().union(current.arrivingAt(g)).withKey(key)]]
  [[current.get(g).shards.keys().withKey(key)]]
  tree_shards keyIsFound
)
add_broken_rule(
  route.caller_trusts_every_cache route.qnt
  [[if (search.fromWrongGroup) Set() else top.cached(every, true))]]
  [[top.cached(every, true))]]
  tree_shards keyIsFound
)
add_broken_rule(
  route.caller_must_ask_every_process route.qnt
  [[2 * current.get(g).processes.exclude(asked).size() <=
      current.get(g).processes.size())]]
  [[current.get(g).processes.subseteq(asked))]]
  tree_five keyIsFound
)

# The copies of a group.
add_broken_rule(
  raft.half_is_enough raft.qnt
  [[2 * some.size() > copies.keys().size()]]
  [[2 * some.size() >= copies.keys().size()]]
  raft_four oneLeads
)
add_broken_rule(
  raft.entries_of_older_leaders_count raft.qnt
  [[copies.get(p).term == copies.get(leader).term and
        copies.get(p).writes.length() >= count))]]
  [[copies.get(p).writes.length() >= count))]]
  raft_four committedStays
)
add_broken_rule(
  raft.leader_misses_entries raft.qnt
  [[copies.get(p).term == copies.get(process).term and
        copies.get(p).writes.length() <= copies.get(process).writes.length(),]]
  [[copies.get(p).term == copies.get(process).term,]]
  raft_four committedStays
)
add_broken_rule(
  raft.leader_needs_every_vote raft.qnt
  [[some.contains(process) and copies.isMajority(some))]]
  [[some == copies.keys())]]
  raft_four processesCanBeLost
)
add_broken_rule(
  raft.leader_asks_nobody raft.qnt
  [[else copies.majoritiesWith(process).map(some =>]]
  [[else Set(Set(process)).map(some =>]]
  raft_four oneLeads
)
add_broken_rule(
  raft.two_leaders_have_the_same_term raft.qnt
  [[term: old.term + 1 }]]
  [[term: old.term }]]
  raft_four oneLeads
)
add_broken_rule(
  raft.any_process_adds_entries raft.qnt
  [[copies.thinksItLeads(leader),
    entry.inMove implies]]
  [[entry.inMove implies]]
  raft_four actsLikeTheLog
)
add_broken_rule(
  raft.late_message_removes_entries raft.qnt
  [[old.term == new.term and old.writes.length() < count]]
  [[old.term == new.term]]
  raft_four committedStays
)
add_broken_rule(
  raft.old_leader_changes_a_copy raft.qnt
  [[old.term < new.term or (old.term == new.term and old.writes.length() < count),]]
  ""
  raft_four oneLeads
)
add_broken_rule(
  raft.process_leaves_before_entries_are_safe raft.qnt
  [[changed.majorityHas(leader, copies.committedBy(leader)),]]
  ""
  raft_joins committedStays
)
add_broken_rule(
  raft.change_overtakes_entries raft.qnt
  [[changed.majorityHas(leader, change),]]
  ""
  raft_joins nothingIsOvertaken
)
add_broken_rule(
  raft.new_group_does_not_agree raft.qnt
  [[changed.majorityHas(leader, change),
    changed.majorityHas(leader, copies.committedBy(leader)),]]
  ""
  raft_joins leaderIsFound
)
add_broken_rule(
  raft.another_process_changes_the_group raft.qnt
  [[change != NO_CHANGE and copies.leads(leader),]]
  [[change != NO_CHANGE,]]
  raft_joins oneLeads
)
add_broken_rule(
  raft.processes_change_during_a_move raft.qnt
  [[not(copies.get(leader).writes.isInMove()),]]
  ""
  raft_joins noMoveMeanwhile
)
add_broken_rule(
  raft.move_starts_during_a_change raft.qnt
  [[change == NO_CHANGE,
      not(copies.leads(leader)),]]
  [[true,]]
  raft_joins noMoveMeanwhile
)
add_broken_rule(
  raft.new_leader_keeps_a_change_that_it_misses raft.qnt
  [[if (change <= old.writes.length()) Set(change, NO_CHANGE)]]
  [[if (true) Set(change, NO_CHANGE)]]
  raft_joins_entries noMoveMeanwhile
)
add_broken_rule(
  raft.new_process_counts_too_early raft.qnt
  [[copies.put(process, copies.get(leader))]]
  [[copies.put(process, { ...copies.get(leader), writes: [] })]]
  raft_joins joinIsNotHeldUp
)
add_broken_rule(
  raft.step_loses_committed_entries log.qnt
  [[old.canCommitTo(new.committed) and (new]]
  [[(new]]
  raft_four isLogStepIsRight
)

# Transactions of a group.
add_broken_rule(
  transaction.write_does_not_end_the_transaction transaction.qnt
  [[transactions' = transactions.set(id, { ...t, isOpen: false }),]]
  [[transactions' = transactions,]]
  transaction_clients actsLikeTheGroup
)
add_broken_rule(
  transaction.another_leader_takes_the_write transaction.qnt
  [[log.give(t.term,]]
  [[log.give(log.term,]]
  transaction_clients actsLikeTheGroup
)
add_broken_rule(
  transaction.write_leaves_its_shard transaction.qnt
  [[request != NOTHING and request.isWithin(t.shard),]]
  [[request != NOTHING,]]
  transaction_splits actsLikeTheGroup
)
add_broken_rule(
  transaction.snapshot_shows_waiting_writes transaction.qnt
  [[seen: log.committedOnes()]]
  [[seen: log.entries]]
  transaction_clients actsLikeTheGroup
)
add_broken_rule(
  transaction.old_leader_starts_transactions transaction.qnt
  [[seen: log.committedOnes()]]
  [[seen: log.entries.slice(0, 1)]]
  transaction_clients actsLikeTheGroup
)
add_broken_rule(
  transaction.check_ignores_waiting_writes transaction.qnt
  [[val content = log.entries.contentAfter()]]
  [[val content = log.committedOnes().contentAfter()]]
  transaction_clients actsLikeTheGroup
)
add_broken_rule(
  transaction.write_is_answered_too_early transaction.qnt
  [[bool = log.committedOnes().hasWrite(id)]]
  [[bool = log.entries.hasWrite(id)]]
  transaction_clients actsLikeTheGroup
)
add_broken_rule(
  transaction.transactions_survive_a_move transaction.qnt
  [[if (old.contains(t.shard)) { ...t, isOpen: false } else t]]
  [[t]]
  transaction_moves runsOnlyInItsShard
)
add_broken_rule(
  transaction.transaction_starts_after_a_change transaction.qnt
  [[.filter(s => isServed(s)).oneOf()]]
  [[.oneOf()]]
  transaction_moves runsOnlyInItsShard
)
add_broken_rule(
  transaction.shard_changes_twice_at_once transaction.qnt
  [[old.forall(s => isServed(s)),]]
  ""
  transaction_shards shardsFit
)
add_broken_rule(
  transaction.shard_is_taken_over_twice transaction.qnt
  [[log.entries.shardsAfter().union(log.committedOnes().shardsAfter())
      .forall(s => s.keysIn().intersect(shard.keysIn()) == Set())]]
  [[true]]
  transaction_moves actsLikeTheGroup
)
add_broken_rule(
  transaction.shard_comes_back_too_early transaction.qnt
  [[log.entries.shardsAfter().union(log.committedOnes().shardsAfter())]]
  [[log.entries.shardsAfter()]]
  transaction_moves actsLikeTheGroup
)
add_broken_rule(
  transaction.old_content_comes_back transaction.qnt
  [[change({ removes: Set(shard), puts: content }]]
  [[change({ removes: Set(), puts: content }]]
  transaction_splits actsLikeTheGroup
)
add_broken_rule(
  transaction.number_is_used_again transaction.qnt
  [[not(transactions.keys().contains(id)),]]
  ""
  transaction_clients actsLikeTheGroup
)
add_broken_rule(
  transaction.old_leader_goes_on transaction.qnt
  [[(transactions.get(id).isOpen and transactions.get(id).term == log.term))]]
  [[transactions.get(id).isOpen)]]
  transaction_leaders newLeaderAborts
)
add_broken_rule(
  transaction.split_loses_keys transaction.qnt
  [[Set({ begin: shard.begin, end: key }, { begin: key, end: shard.end })]]
  [[Set({ begin: shard.begin, end: key })]]
  transaction_splits shardsFit
)
add_broken_rule(
  transaction.merge_loses_keys transaction.qnt
  [[Set({ begin: first.begin, end: second.end })]]
  [[Set(first)]]
  transaction_shards shardsFit
)
add_broken_rule(
  transaction.split_changes_content transaction.qnt
  [[change(puts(Map()), Set(shard),
      Set({]]
  [[change(puts(Map(shard.begin -> "moved")), Set(shard),
      Set({]]
  transaction_splits actsLikeTheGroup
)
add_broken_rule(
  transaction.entry_changes_after_its_shard_has_left transaction.qnt
  [[log.entries.shardsAfter().exclude(old).union(new).exists(s => s.covers(k))),]]
  [[true),]]
  transaction_levels shardsFit
)
add_broken_rule(
  transaction.client_asks_for_nothing transaction.qnt
  [[t.isOpen and request != NOTHING and]]
  [[t.isOpen and]]
  transaction_splits actsLikeTheGroup
)

# Messages between groups.
add_broken_rule(
  messages.offer_holds_after_a_refusal messages.qnt
  [[all { holds, does(m.to, { ...group, offer: 0 }, Set(refuses)) },]]
  [[all { holds, does(m.to, group, Set(refuses)) },]]
  messages_moves safe
)
add_broken_rule(
  messages.group_refuses_after_it_has_left messages.qnt
  [[== { to: m.from, agreement: m.agreement }) Set(leaves)]]
  [[== { to: m.from, agreement: m.agreement }) Set(leaves, refuses)]]
  messages_moves safe
)
add_broken_rule(
  messages.shard_moves_while_an_entry_is_wrong messages.qnt
  [[holds and group.isSettled(),]]
  [[holds and group.servesIt() and group.last == 0,]]
  messages_moves safe
)
add_broken_rule(
  messages.shard_moves_again_too_early messages.qnt
  [[group.servesIt() and group.last == 0 and group.isNamed()]]
  [[group.servesIt() and group.isNamed()]]
  messages_keys safe
)
add_broken_rule(
  messages.group_agrees_twice messages.qnt
  [[group.number == 0 and group.agreed == NOTHING_AGREED,]]
  [[group.number == 0,]]
  messages_keys safe
)
add_broken_rule(
  messages.shard_arrives_twice messages.qnt
  [[group.agreed.agreement == m.agreement,
          does(m.to, { ...group, number]]
  [[does(m.to, { ...group, number]]
  messages_moves safe
)
add_broken_rule(
  messages.old_refusal_counts messages.qnt
  [[group.agreed.agreement == m.agreement,
          does(m.to, { ...group, agreed]]
  [[does(m.to, { ...group, agreed]]
  messages_moves safe
)
add_broken_rule(
  messages.old_request_changes_an_entry messages.qnt
  [[old == m or old.number < m.number or
            (old.number == m.number and old.version < m.version),]]
  [[m.number > 0,]]
  messages_moves safe
)
add_broken_rule(
  messages.request_does_not_say_the_version messages.qnt
  [[(old.number == m.number and old.version < m.version),]]
  [[old.number == m.number,]]
  messages_moves safe
)
add_broken_rule(
  messages.old_answer_counts messages.qnt
  [[group.number == m.number and group.version == m.version,]]
  [[group.number == m.number,]]
  messages_moves safe
)
add_broken_rule(
  messages.old_is_right_counts messages.qnt
  [[group.number < m.number,
          does(m.to]]
  [[group.number < m.number or group.left != NOBODY,
          does(m.to]]
  messages_moves safe
)
add_broken_rule(
  messages.old_lets_go_counts messages.qnt
  [[all { group.number == m.number, does(m.to, { ...group, last: 0 }, Set()) }]]
  [[all { group.number != 0, does(m.to, { ...group, last: 0 }, Set()) }]]
  messages_moves safe
)
add_broken_rule(
  messages.number_stays_as_it_is messages.qnt
  [[number: m.number + 1,]]
  [[number: m.number,]]
  messages_moves safe
)
add_broken_rule(
  messages.group_changes_after_it_has_agreed messages.qnt
  [[group.agreed == NOTHING_AGREED and (group.number == 0 or group.isSettled()),]]
  [[group.number == 0 or group.isSettled(),]]
  messages_moves safe
)
add_broken_rule(
  messages.group_changes_while_an_entry_is_wrong messages.qnt
  [[group.agreed == NOTHING_AGREED and (group.number == 0 or group.isSettled()),]]
  [[group.agreed == NOTHING_AGREED and (group.number == 0 or group.servesIt()),]]
  messages_moves safe
)
add_broken_rule(
  messages.new_group_asks_only_once messages.qnt
  [[does(id, groups.get(id), Set())]]
  [[all {
    groups.get(id).agreed == NOTHING_AGREED, does(id, groups.get(id), Set()) }]]
  messages_end movesEnd
)
add_broken_rule(
  messages.old_group_says_only_once_that_it_has_left messages.qnt
  [[== { to: m.from, agreement: m.agreement }) Set(leaves)]]
  [[== { to: m.from, agreement: m.agreement }) Set()]]
  messages_end movesEnd
)
add_broken_rule(
  messages.old_group_refuses_only_once messages.qnt
  [[            else Set(refuses)) },]]
  [[            else Set()) },]]
  messages_end movesEnd
)
add_broken_rule(
  messages.old_group_lets_go_only_once messages.qnt
  [[group.number < m.number,
          does(m.to]]
  [[group.left != NOBODY and group.number < m.number,
          does(m.to]]
  messages_end movesEnd
)
add_broken_rule(
  messages.entry_is_confirmed_only_once messages.qnt
  [[old == m or old.number < m.number or]]
  [[old.number < m.number or]]
  messages_end movesEnd
)
add_broken_rule(
  messages.simple_move_ends_too_early moves.qnt
  [[move.has == move.gets and move.keeps != move.has and move.isRight()]]
  [[move.has == move.gets and move.keeps != move.has]]
  tree_five actsLikeTheMoves
)
add_broken_rule(
  messages.simple_group_changes_during_a_move moves.qnt
  [[else move.gets != group and move.keeps != group]]
  [[else move.keeps != group]]
  tree_five actsLikeTheMoves
)
add_broken_rule(
  joining.process_agrees_twice joining.qnt
  [[process.agreed == NOTHING_AGREED,
          processDoes]]
  [[process.count >= 0,
          processDoes]]
  joining_groups safe
)
add_broken_rule(
  joining.offer_holds_after_a_refusal joining.qnt
  [[all { holds, groupDoes(m.to, { ...group, offer: 0 }, refusal) },]]
  [[all { holds, groupDoes(m.to, group, refusal) },]]
  joining_groups safe
)
add_broken_rule(
  joining.group_refuses_its_own_process joining.qnt
  [[not(holds) and not(isIn),]]
  [[not(holds),]]
  joining_groups safe
)
add_broken_rule(
  joining.old_message_frees_a_process joining.qnt
  [[process.agreed.agreement == m.agreement,]]
  [[process.agreed != NOTHING_AGREED,]]
  joining_groups safe
)
add_broken_rule(
  joining.process_asks_only_once joining.qnt
  [[action asksAgain(process: int): bool = processDoes(process, processes.get(process))]]
  [[action asksAgain(process: int): bool =
    all { processes.get(process).count == 0, processDoes(process, processes.get(process)) }]]
  joining_groups nobodyWaits
)
add_broken_rule(
  joining.group_answers_only_once joining.qnt
  [[not(holds) and not(isIn),]]
  [[false,]]
  joining_groups nobodyWaits
)

# The whole store, on the simple models.
add_broken_rule(
  kalanjiyam.transactions_survive_a_change kalanjiyam.qnt
  [[groups.setBy(by, g => g.abort(g.running.keys().filter(id =>
      old.contains(g.running.get(id).scope)))),]]
  [[groups,]]
  promises_clients actsLikeOneStore
)
add_broken_rule(
  kalanjiyam.transactions_survive_a_merge kalanjiyam.qnt
  [[owners.get(first).has, Set(first, second)),]]
  [[owners.get(first).has, Set(first)),]]
  promises_splits actsLikeOneStore
)
add_broken_rule(
  kalanjiyam.transactions_survive_a_split kalanjiyam.qnt
  [[changes(owners.split(shard, key), owners.get(shard).has, Set(shard)),]]
  [[changes(owners.split(shard, key), owners.get(shard).has, Set()),]]
  promises_splits actsLikeOneStore
)
add_broken_rule(
  kalanjiyam.old_group_writes_during_a_move kalanjiyam.qnt
  [[changes(owners.giveUp(shard, new), owners.get(shard).has, Set(shard)),]]
  [[changes(owners.giveUp(shard, new), owners.get(shard).has, Set()),]]
  promises_clients nothingRunsThere
)
add_broken_rule(
  kalanjiyam.new_group_does_not_copy kalanjiyam.qnt
  [[g.fill(shard, groups.get(owner.has).content.within(shard))),]]
  [[g),]]
  promises_clients actsLikeOneStore
)
add_broken_rule(
  kalanjiyam.old_content_comes_back group.qnt
  [[{ removes: Set(r), puts: content }]]
  [[{ removes: Set(), puts: content }]]
  promises_clients actsLikeOneStore
)
add_broken_rule(
  kalanjiyam.old_group_starts_transactions kalanjiyam.qnt
  [[nondet shard = owners.served().filter(s => s.covers(key)).oneOf()]]
  [[nondet shard = owners.keys().filter(s => s.covers(key)).oneOf()]]
  promises_clients actsLikeOneStore
)
add_broken_rule(
  kalanjiyam.two_groups_merge_their_shards owners.qnt
  [[first.end == second.begin and owners.get(first) == owners.get(second)]]
  [[first.end == second.begin]]
  promises_splits actsLikeOneStore
)
add_broken_rule(
  kalanjiyam.merge_skips_a_shard owners.qnt
  [[first.end == second.begin]]
  [[first.end <= second.begin]]
  promises_merges everyKeyHasOneShard
)
add_broken_rule(
  kalanjiyam.step_moves_a_shard_on_its_way owners.qnt
  [[old.canGiveUp(s, new.get(s).gets) and]]
  [[true and]]
  promises_clients isChangeIsRight
)
add_broken_rule(
  kalanjiyam.step_splits_a_shard_on_its_way owners.qnt
  [[old.canSplit(s, k) and new]]
  [[new]]
  promises_splits isChangeIsRight
)
add_broken_rule(
  kalanjiyam.committed_is_told_as_aborted kalanjiyam.qnt
  [[committed.contains(id)) Committed]]
  [[committed.contains(id)) Aborted]]
  promises_clients statusIsRight
)
add_broken_rule(
  kalanjiyam.group_answers_for_another_one kalanjiyam.qnt
  [[statusFrom(startedIn.get(id), id)]]
  [[statusFrom(1, id)]]
  promises_clients statusIsRight
)
add_broken_rule(
  kalanjiyam.request_changes_on_its_way kalanjiyam.qnt
  [[group.ask(id, request)]]
  [[group.ask(id, { ...request, watched: Set() })]]
  promises_clients requestsAreAsSent
)
add_broken_rule(
  kalanjiyam.only_the_first_shard_arrives promises.qnt
  [[    KEYS.keysIn().forall(key =>
      strongFair]]
  [[    Set(KEYS.begin).forall(key =>
      strongFair]]
  promises_answers everyoneGetsAnAnswer
)
add_broken_rule(
  kalanjiyam.group_never_commits kalanjiyam.qnt
  [[group.canCommit(id),]]
  [[group.canCommit(id) and false,]]
  promises_answers everyoneGetsAnAnswer
)
