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
  else()
    set(proofs promises.qnt)
  endif()
  add_promise_check(broken.${name} ${copy}/${proofs} ${proof} ${promise} violation)
  set(next_port ${next_port} PARENT_SCOPE)
endfunction()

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
