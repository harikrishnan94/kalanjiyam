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

  if(proof MATCHES "^tree_")
    set(proofs tree_promises.qnt)
  elseif(proof MATCHES "^(store|cluster|finding|copies|transactions|messages|joining)_")
    set(proofs ${CMAKE_MATCH_1}_proof.qnt)
  else()
    set(proofs promises.qnt)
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
  finding.group_does_not_wait_for_entries finding.qnt
  [[isRouted(s, g) and oldGroups(s) == Set())]]
  [[oldGroups(s) == Set())]]
  finding_five keyIsFound
)
add_broken_rule(
  finding.group_changes_while_another_keeps_its_shard finding.qnt
  [[isRouted(s, g) and oldGroups(s) == Set())]]
  [[isRouted(s, g))]]
  finding_all keyIsFound
)
add_broken_rule(
  finding.process_joins_two_groups finding.qnt
  [[groups.keys().forall(other =>
        not(groups.get(other).processes.contains(process))),]]
  [[not(group.processes.contains(process)),]]
  finding_processes oneOwner
)
add_broken_rule(
  finding.process_leaves_during_a_move finding.qnt
  [[isQuiet(g) and
      groups.servedBy(g)]]
  [[groups.servedBy(g)]]
  finding_all keyIsFound
)
add_broken_rule(
  finding.old_group_forgets_too_early finding.qnt
  [[canForget(shard, old),]]
  ""
  finding_shards keyIsFound
)
add_broken_rule(
  finding.shard_moves_again_too_early finding.qnt
  [[canChange(s) and not(isRoot(s))]]
  [[not(isRoot(s))]]
  finding_shards waitIsNeeded
)
add_broken_rule(
  finding.two_groups_merge_their_shards finding.qnt
  [[groupOf(first) == groupOf(second),]]
  ""
  finding_shards oneOwner
)
add_broken_rule(
  finding.merge_skips_a_shard finding.qnt
  [[first.range.end == second.range.begin]]
  [[first.range.end <= second.range.begin]]
  finding_table_shards actsLikeTheTable
)
add_broken_rule(
  finding.groups_wait_for_each_other finding.qnt
  [[groups.arrivingAt(new).contains(shard),]]
  [[groups.arrivingAt(new).contains(shard), groups.get(new).leaving == Map(),]]
  finding_ends movesEnd
)
add_broken_rule(
  finding.entries_stay_wrong finding_proof.qnt
  [[all { shards.contains(shard), updateEntry(shard, key) },]]
  ""
  finding_ends groupSettles
)
add_broken_rule(
  finding.level_is_added_twice finding.qnt
  [[filter(s => s.level > shard.level
      and groups.get(g).shards.get(s).get(key).level < shard.level)]]
  [[filter(s => s.level > shard.level)]]
  finding_levels oneOwner
)
add_broken_rule(
  finding.another_group_adds_a_level finding.qnt
  [[groups.keys().filter(g => covered.forall(k => above(g, k) != Set()))]]
  [[groups.keys()]]
  finding_levels keyIsFound
)
add_broken_rule(
  finding.another_group_removes_a_level finding.qnt
  [[groups.servedBy(groupOf(shard)).exists(s => isAbove(s, k))),]]
  [[true),]]
  finding_levels keyIsFound
)
add_broken_rule(
  finding.level_is_removed_for_one_of_its_keys finding.qnt
  [[shard.range.keysIn().forall(k =>
        groups.servedBy]]
  [[shard.range.keysIn().exists(k =>
        groups.servedBy]]
  finding_deep keyIsFound
)
add_broken_rule(
  finding.level_is_added_to_a_shard_on_its_way finding.qnt
  [[def above(g, key) = groups.servedBy(g)]]
  [[def above(g, key) = shardsOf(g)]]
  finding_deep keyIsFound
)
add_broken_rule(
  finding.level_is_removed_from_a_shard_on_its_way finding.qnt
  [[groups.servedBy(groupOf(shard)).exists(s => isAbove(s, k))),]]
  [[group.shards.keys().exists(s => isAbove(s, k))),]]
  finding_deep keyIsFound
)
add_broken_rule(
  finding.request_does_not_say_the_level finding.qnt
  [[.filter(s => s.level <= level)]]
  [[.fold(Set(), (lowest, s) =>
        if (lowest.exists(l => l.level < s.level)) lowest else Set(s))]]
  finding_processes keyIsFound
)
add_broken_rule(
  finding.old_group_says_nothing finding.qnt
  [[current.get(g).shards.keys().union(current.arrivingAt(g)).withKey(key)]]
  [[current.servedBy(g).union(current.arrivingAt(g)).withKey(key)]]
  finding_shards keyIsFound
)
add_broken_rule(
  finding.new_group_says_nothing finding.qnt
  [[current.get(g).shards.keys().union(current.arrivingAt(g)).withKey(key)]]
  [[current.get(g).shards.keys().withKey(key)]]
  finding_shards keyIsFound
)
add_broken_rule(
  finding.caller_trusts_every_cache finding.qnt
  [[if (search.fromWrongGroup) Set() else top.cached(every, true))]]
  [[top.cached(every, true))]]
  finding_shards keyIsFound
)
add_broken_rule(
  finding.caller_must_ask_every_process finding.qnt
  [[2 * current.get(g).processes.exclude(asked).size() <=
      current.get(g).processes.size())]]
  [[current.get(g).processes.subseteq(asked))]]
  finding_five keyIsFound
)

# The copies of a group.
add_broken_rule(
  copies.half_is_enough copies.qnt
  [[2 * some.size() > copies.keys().size()]]
  [[2 * some.size() >= copies.keys().size()]]
  copies_four oneLeads
)
add_broken_rule(
  copies.entries_of_older_leaders_count copies.qnt
  [[copies.get(p).term == copies.get(leader).term and
        copies.get(p).writes.length() >= count))]]
  [[copies.get(p).writes.length() >= count))]]
  copies_four committedStays
)
add_broken_rule(
  copies.leader_misses_entries copies.qnt
  [[copies.get(p).term == copies.get(process).term and
        copies.get(p).writes.length() <= copies.get(process).writes.length(),]]
  [[copies.get(p).term == copies.get(process).term,]]
  copies_four committedStays
)
add_broken_rule(
  copies.leader_needs_every_vote copies.qnt
  [[some.contains(process) and copies.isMajority(some))]]
  [[some == copies.keys())]]
  copies_four othersCanGoOn
)
add_broken_rule(
  copies.leader_asks_nobody copies.qnt
  [[else copies.majoritiesWith(process).map(some =>]]
  [[else Set(Set(process)).map(some =>]]
  copies_four oneLeads
)
add_broken_rule(
  copies.two_leaders_have_the_same_term copies.qnt
  [[term: old.term + 1 }]]
  [[term: old.term }]]
  copies_four oneLeads
)
add_broken_rule(
  copies.any_process_adds_entries copies.qnt
  [[copies.thinksItLeads(leader),
    copies' = copies.setBy(leader,]]
  [[copies' = copies.setBy(leader,]]
  copies_four actsLikeTheLog
)
add_broken_rule(
  copies.late_message_removes_entries copies.qnt
  [[old.term == new.term and old.writes.length() < count]]
  [[old.term == new.term]]
  copies_four committedStays
)
add_broken_rule(
  copies.old_leader_changes_a_copy copies.qnt
  [[old.term < new.term or (old.term == new.term and old.writes.length() < count),]]
  ""
  copies_four oneLeads
)
add_broken_rule(
  copies.process_leaves_before_entries_are_safe copies.qnt
  [[changed.majorityHas(leader, copies.committedBy(leader)),]]
  ""
  copies_joins committedStays
)
add_broken_rule(
  copies.change_overtakes_entries copies.qnt
  [[changed.majorityHas(leader, change),]]
  ""
  copies_joins nothingIsOvertaken
)
add_broken_rule(
  copies.new_group_does_not_agree copies.qnt
  [[changed.majorityHas(leader, change),
    changed.majorityHas(leader, copies.committedBy(leader)),]]
  ""
  copies_joins leaderIsFound
)
add_broken_rule(
  copies.another_process_changes_the_group copies.qnt
  [[change != NO_CHANGE and copies.leads(leader),]]
  [[change != NO_CHANGE,]]
  copies_joins oneLeads
)
add_broken_rule(
  copies.new_process_counts_too_early copies.qnt
  [[copies.put(process, copies.get(leader))]]
  [[copies.put(process, { ...copies.get(leader), writes: [] })]]
  copies_joins joinIsNotHeldUp
)
add_broken_rule(
  copies.step_loses_committed_entries log.qnt
  [[old.canCommitTo(new.committed) and (new]]
  [[(new]]
  copies_four isLogStepIsRight
)

# Transactions of a group.
add_broken_rule(
  transactions.write_does_not_end_the_transaction transactions.qnt
  [[opened' = opened.set(id, { ...t, isOpen: false }),]]
  [[opened' = opened,]]
  transactions_clients actsLikeTheGroup
)
add_broken_rule(
  transactions.another_leader_takes_the_write transactions.qnt
  [[log.give(t.term,]]
  [[log.give(log.term,]]
  transactions_clients actsLikeTheGroup
)
add_broken_rule(
  transactions.write_leaves_its_shard transactions.qnt
  [[request != NOTHING and request.isWithin(t.shard),]]
  [[request != NOTHING,]]
  transactions_splits actsLikeTheGroup
)
add_broken_rule(
  transactions.snapshot_shows_waiting_writes transactions.qnt
  [[seen: log.committedOnes()]]
  [[seen: log.entries]]
  transactions_clients actsLikeTheGroup
)
add_broken_rule(
  transactions.old_leader_starts_transactions transactions.qnt
  [[seen: log.committedOnes()]]
  [[seen: log.entries.slice(0, 1)]]
  transactions_clients actsLikeTheGroup
)
add_broken_rule(
  transactions.check_ignores_waiting_writes transactions.qnt
  [[val content = log.entries.contentAfter()]]
  [[val content = log.committedOnes().contentAfter()]]
  transactions_clients actsLikeTheGroup
)
add_broken_rule(
  transactions.write_is_answered_too_early transactions.qnt
  [[bool = log.committedOnes().hasWrite(id)]]
  [[bool = log.entries.hasWrite(id)]]
  transactions_clients actsLikeTheGroup
)
add_broken_rule(
  transactions.transactions_survive_a_move transactions.qnt
  [[if (old.contains(t.shard)) { ...t, isOpen: false } else t]]
  [[t]]
  transactions_moves runsOnlyInItsShard
)
add_broken_rule(
  transactions.transaction_starts_after_a_change transactions.qnt
  [[.filter(s => isServed(s)).oneOf()]]
  [[.oneOf()]]
  transactions_moves runsOnlyInItsShard
)
add_broken_rule(
  transactions.shard_changes_twice_at_once transactions.qnt
  [[old.forall(s => isServed(s)),]]
  ""
  transactions_shards shardsFit
)
add_broken_rule(
  transactions.shard_is_taken_over_twice transactions.qnt
  [[log.entries.shardsAfter().union(log.committedOnes().shardsAfter())
      .forall(s => s.keysIn().intersect(shard.keysIn()) == Set()),]]
  ""
  transactions_moves actsLikeTheGroup
)
add_broken_rule(
  transactions.shard_comes_back_too_early transactions.qnt
  [[log.entries.shardsAfter().union(log.committedOnes().shardsAfter())]]
  [[log.entries.shardsAfter()]]
  transactions_moves actsLikeTheGroup
)
add_broken_rule(
  transactions.old_content_comes_back transactions.qnt
  [[change({ removes: Set(shard), puts: content }]]
  [[change({ removes: Set(), puts: content }]]
  transactions_splits actsLikeTheGroup
)
add_broken_rule(
  transactions.number_is_used_again transactions.qnt
  [[not(opened.keys().contains(id)),]]
  ""
  transactions_clients actsLikeTheGroup
)
add_broken_rule(
  transactions.old_leader_goes_on transactions.qnt
  [[(opened.get(id).isOpen and opened.get(id).term == log.term))]]
  [[opened.get(id).isOpen)]]
  transactions_leaders newLeaderAborts
)
add_broken_rule(
  transactions.split_loses_keys transactions.qnt
  [[Set({ begin: shard.begin, end: key }, { begin: key, end: shard.end })]]
  [[Set({ begin: shard.begin, end: key })]]
  transactions_splits shardsFit
)
add_broken_rule(
  transactions.merge_loses_keys transactions.qnt
  [[Set({ begin: first.begin, end: second.end })]]
  [[Set(first)]]
  transactions_shards shardsFit
)
add_broken_rule(
  transactions.split_changes_content transactions.qnt
  [[change(puts(Map()), Set(shard),
      Set({]]
  [[change(puts(Map(shard.begin -> "moved")), Set(shard),
      Set({]]
  transactions_splits actsLikeTheGroup
)
add_broken_rule(
  transactions.client_asks_for_nothing transactions.qnt
  [[t.isOpen and request != NOTHING and]]
  [[t.isOpen and]]
  transactions_splits actsLikeTheGroup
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
  finding_five actsLikeTheMoves
)
add_broken_rule(
  messages.simple_group_changes_during_a_move moves.qnt
  [[else move.gets != group and move.keeps != group]]
  [[else move.keeps != group]]
  finding_five actsLikeTheMoves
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
  cluster.transactions_survive_a_change cluster.qnt
  [[groups.setBy(by, g => g.abort(g.running.keys().filter(id =>
      old.contains(g.running.get(id).scope)))),]]
  [[groups,]]
  cluster_clients actsLikeOneStore
)
add_broken_rule(
  cluster.transactions_survive_a_merge cluster.qnt
  [[owners.get(first).has, Set(first, second)),]]
  [[owners.get(first).has, Set(first)),]]
  cluster_splits actsLikeOneStore
)
add_broken_rule(
  cluster.transactions_survive_a_split cluster.qnt
  [[changes(owners.split(shard, key), owners.get(shard).has, Set(shard)),]]
  [[changes(owners.split(shard, key), owners.get(shard).has, Set()),]]
  cluster_splits actsLikeOneStore
)
add_broken_rule(
  cluster.old_group_writes_during_a_move cluster.qnt
  [[changes(owners.giveUp(shard, new), owners.get(shard).has, Set(shard)),]]
  [[changes(owners.giveUp(shard, new), owners.get(shard).has, Set()),]]
  cluster_clients nothingRunsThere
)
add_broken_rule(
  cluster.new_group_does_not_copy cluster.qnt
  [[g.fill(shard, groups.get(owner.has).content.within(shard))),]]
  [[g),]]
  cluster_clients actsLikeOneStore
)
add_broken_rule(
  cluster.old_content_comes_back group.qnt
  [[{ removes: Set(r), puts: content }]]
  [[{ removes: Set(), puts: content }]]
  cluster_clients actsLikeOneStore
)
add_broken_rule(
  cluster.old_group_starts_transactions cluster.qnt
  [[nondet shard = owners.served().filter(s => s.covers(key)).oneOf()]]
  [[nondet shard = owners.keys().filter(s => s.covers(key)).oneOf()]]
  cluster_clients actsLikeOneStore
)
add_broken_rule(
  cluster.two_groups_merge_their_shards owners.qnt
  [[first.end == second.begin and owners.get(first) == owners.get(second)]]
  [[first.end == second.begin]]
  cluster_splits actsLikeOneStore
)
add_broken_rule(
  cluster.merge_skips_a_shard owners.qnt
  [[first.end == second.begin]]
  [[first.end <= second.begin]]
  cluster_merges everyKeyHasOneShard
)
add_broken_rule(
  cluster.step_moves_a_shard_on_its_way owners.qnt
  [[old.canGiveUp(s, new.get(s).gets) and]]
  [[true and]]
  cluster_clients isChangeIsRight
)
add_broken_rule(
  cluster.step_splits_a_shard_on_its_way owners.qnt
  [[old.canSplit(s, k) and new]]
  [[new]]
  cluster_splits isChangeIsRight
)
add_broken_rule(
  cluster.committed_is_told_as_aborted cluster.qnt
  [[committed.contains(id)) Committed]]
  [[committed.contains(id)) Aborted]]
  cluster_clients statusIsRight
)
add_broken_rule(
  cluster.group_answers_for_another_one cluster.qnt
  [[statusFrom(startedIn.get(id), id)]]
  [[statusFrom(1, id)]]
  cluster_clients statusIsRight
)
add_broken_rule(
  cluster.request_changes_on_its_way cluster.qnt
  [[group.ask(id, request)]]
  [[group.ask(id, { ...request, watched: Set() })]]
  cluster_clients requestsAreAsSent
)
add_broken_rule(
  cluster.only_the_first_shard_arrives cluster_proof.qnt
  [[    KEYS.keysIn().forall(key =>
      strongFair]]
  [[    Set(KEYS.begin).forall(key =>
      strongFair]]
  cluster_answers everyoneGetsAnAnswer
)
add_broken_rule(
  cluster.group_never_commits cluster.qnt
  [[group.canCommit(id),]]
  [[group.canCommit(id) and false,]]
  cluster_answers everyoneGetsAnAnswer
)

# Transactions.
add_broken_rule(
  write_does_not_end_the_transaction kalanjiyam.qnt
  [[else copies),
        removeTransactions(Set(id)),]]
  [[else copies),
        keepTransactions,]]
  promises_leaders allOrNothing
)
add_broken_rule(
  write_sent_again_is_taken kalanjiyam.qnt
  [[if (not(isOpen(id))) unchanged else {]]
  [[if (not(isOpen(id))) all {
      setCopies(1, copiesOf(1).add(leaderOf(1), { id: id, changes: changes })),
      keepTransactions,
    } else {]]
  promises_leaders allOrNothing
)
add_broken_rule(
  another_leader_takes_the_write kalanjiyam.qnt
  [[copies.thinksItLeads(p) and copies.get(p).term == t.term).oneOf()]]
  [[copies.thinksItLeads(p)).oneOf()]]
  promises_leaders answersStay
)
add_broken_rule(
  snapshot_shows_waiting_writes kalanjiyam.qnt
  [[copies.committedBy(process).after().within(shard.range)]]
  [[copies.get(process).writes.after().within(shard.range)]]
  promises_leaders oneMoment
)
add_broken_rule(
  old_leader_starts_transactions kalanjiyam.qnt
  [[copies.leads(process),]]
  [[copies.thinksItLeads(process),]]
  promises_leaders oneMoment
)
add_broken_rule(
  check_ignores_waiting_writes kalanjiyam.qnt
  [[contents(id, r) == copies.get(process).writes.after().within(r)]]
  [[contents(id, r) == copies.committedBy(process).after().within(r)]]
  promises_leaders stillTrue
)
add_broken_rule(
  write_is_answered_too_early kalanjiyam.qnt
  [[committed(g).has(id)]]
  [[copiesOf(g).get(leaderOf(g)).writes.has(id)]]
  promises_leaders answersStay
)

# Copies.
add_broken_rule(
  half_is_enough raft.qnt
  [[2 * some.size() > copies.keys().size()]]
  [[2 * some.size() >= copies.keys().size()]]
  promises_leaders leaderIsFound
)
add_broken_rule(
  writes_of_older_leaders_count raft.qnt
  [[copies.get(p).term == copy.term and copies.get(p).writes.length() > i]]
  [[copies.get(p).writes.length() > i]]
  promises_leaders answersStay
)
add_broken_rule(
  leader_misses_writes raft.qnt
  [[copies.get(p).term == copies.get(process).term and
        copies.get(p).writes.length() <= copies.get(process).writes.length(),]]
  [[copies.get(p).term == copies.get(process).term,]]
  promises_leaders leaderHasAll
)
add_broken_rule(
  leader_needs_every_vote raft.qnt
  [[some.contains(process) and copies.isMajority(some))]]
  [[some == copies.keys())]]
  promises_leaders processesCanBeLost
)

# Processes that join and leave.
add_broken_rule(
  process_leaves_before_writes_are_safe raft.qnt
  [[changed.committedBy(leader) == changed.get(leader).writes,]]
  ""
  promises_processes answersStay
)
add_broken_rule(
  group_does_not_wait_for_route kalanjiyam.qnt
  [[groups.servedBy(group).forall(s => isRouted(s, group) and oldGroups(s) == Set()),]]
  ""
  promises_processes leaderIsFound
)
add_broken_rule(
  group_changes_while_another_keeps_its_shard kalanjiyam.qnt
  [[isRouted(s, group) and oldGroups(s) == Set()),]]
  [[isRouted(s, group)),]]
  tree_all keyIsFound
)
add_broken_rule(
  process_joins_two_groups kalanjiyam.qnt
  [[groups.keys().forall(g => not(copiesOf(g).keys().contains(process))),]]
  ""
  tree_processes oneOwner
)

# Shards that move, split, and merge.
add_broken_rule(
  transactions_survive_a_move kalanjiyam.qnt
  [[removeTransactions(transactions.keys().filter(id => and {
      changed.contains(transactions.get(id).shard),
      transactions.get(id).group == group,
      transactions.get(id).term == copiesOf(group).get(leaderOf(group)).term,
    })),]]
  [[keepTransactions,]]
  promises_moves nothingIsLost
)
add_broken_rule(
  shard_moves_before_writes_are_safe kalanjiyam.qnt
  [[changed.forall(s => oldGroups(s) == Set() and not(isRoot(s))),
    canChange(group),]]
  [[changed.forall(s => oldGroups(s) == Set() and not(isRoot(s))),]]
  promises_moves nothingIsLost
)
add_broken_rule(
  old_group_starts_transactions kalanjiyam.qnt
  [[    val group = groupOf(shard)
    val copies = copiesOf(group)]]
  [[    nondet group = oldGroups(shard).union(Set(groupOf(shard))).oneOf()
    val copies = copiesOf(group)]]
  promises_moves oneMoment
)
add_broken_rule(
  shard_is_taken_over_twice kalanjiyam.qnt
  [[groups.arrivingAt(new).contains(shard),]]
  ""
  promises_moves nothingIsLost
)
add_broken_rule(
  higher_shard_brings_data kalanjiyam.qnt
  [[val content = contentOf(old, shard)]]
  [[val content = committed(old).after().within(shard.range)]]
  promises_moves_levels nothingIsLost
)
add_broken_rule(
  higher_shard_removes_data kalanjiyam.qnt
  [[if (contentOf(new, shard) == content) copies
          else copies.giveTo(]]
  [[copies.giveTo(]]
  promises_moves_levels nothingIsLost
)
add_broken_rule(
  old_content_comes_back kalanjiyam.qnt
  [[removes: Set(shard.range), puts: content]]
  [[removes: Set(), puts: content]]
  promises_splits nothingIsLost
)
add_broken_rule(
  old_group_forgets_too_early kalanjiyam.qnt
  [[isRouted(shard, group.leaving.get(shard).group),]]
  ""
  tree_shards keyIsFound
)
add_broken_rule(
  shard_moves_again_too_early kalanjiyam.qnt
  [[oldGroups(s) == Set() and not(isRoot(s))]]
  [[not(isRoot(s))]]
  tree_shards waitIsNeeded
)
add_broken_rule(
  two_groups_merge_their_shards kalanjiyam.qnt
  [[groupOf(first) == groupOf(second),]]
  ""
  tree_shards oneOwner
)
add_broken_rule(
  process_leaves_during_a_move kalanjiyam.qnt
  [[groups.get(group).leaving == Map() and groups.arrivingAt(group) == Set(),]]
  ""
  tree_all keyIsFound
)
add_broken_rule(
  groups_wait_for_each_other kalanjiyam.qnt
  [[groups.arrivingAt(new).contains(shard),]]
  [[groups.arrivingAt(new).contains(shard), groups.get(new).leaving == Map(),]]
  tree_all movesEnd
)

# Levels.
add_broken_rule(
  level_is_added_twice kalanjiyam.qnt
  [[filter(s => s.level > shard.level
      and groups.get(g).shards.get(s).get(key).level < shard.level)]]
  [[filter(s => s.level > shard.level)]]
  tree_levels oneOwner
)
add_broken_rule(
  another_group_adds_a_level kalanjiyam.qnt
  [[groups.keys().filter(g => covered.forall(k => above(g, k) != Set()))]]
  [[groups.keys()]]
  tree_levels keyIsFound
)
add_broken_rule(
  another_group_removes_a_level kalanjiyam.qnt
  [[groups.servedBy(groupOf(shard)).exists(s => isAbove(s, k))),]]
  [[true),]]
  tree_levels keyIsFound
)

# Finding a key.
add_broken_rule(
  request_does_not_say_the_level route.qnt
  [[.filter(s => s.level <= level)]]
  [[.fold(Set(), (lowest, s) =>
        if (lowest.exists(l => l.level < s.level)) lowest else Set(s))]]
  tree_processes keyIsFound
)
add_broken_rule(
  old_group_says_nothing route.qnt
  [[groups.get(group).shards.keys().union(groups.arrivingAt(group))]]
  [[groups.servedBy(group).union(groups.arrivingAt(group))]]
  tree_shards keyIsFound
)
add_broken_rule(
  new_group_says_nothing route.qnt
  [[groups.get(group).shards.keys().union(groups.arrivingAt(group))]]
  [[groups.get(group).shards.keys()]]
  tree_shards keyIsFound
)
add_broken_rule(
  caller_asks_one_process raft.qnt
  [[asked.intersect(copies.keys()).exists(p =>]]
  [[asked.intersect(copies.keys()).forall(p =>]]
  promises_processes leaderIsFound
)
add_broken_rule(
  caller_trusts_every_cache route.qnt
  [[if (search.fromWrongGroup) Set() else root.cached(processes, true)]]
  [[root.cached(processes, true)]]
  tree_shards keyIsFound
)
