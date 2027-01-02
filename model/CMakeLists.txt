function(add_quint_test name)
  add_test(
    NAME ${name}
    COMMAND ${CMAKE_SOURCE_DIR}/scripts/quint.sh ${ARGN}
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
  )
endfunction()

# Runs the definitions of a module whose names end with Test.
function(add_examples file module)
  # The default evaluator is a download through GitHub's API, which refuses
  # machines that ask too often. CI machines can share that limit.
  add_quint_test(
    ${module}.examples
    test ${file} --main=${module} --backend=typescript --max-samples=100
  )
endfunction()

# Only these promises are about what happens in the end, and not about each state.
set(
  promises_about_the_end
  everyMoveEnds
  everyGroupGetsToChangeMembers
  noProcessWaitsForever
  everyClientGetsAnAnswer
)

# Goes through every state that a module can reach. The result is "ok" if the promise is
# true in all of them, or "violation" if it must not be.
set(next_port 8900)
function(add_promise_check name file module promise result)
  if(promise IN_LIST promises_about_the_end)
    set(kind temporal)
  else()
    set(kind invariant)
  endif()
  add_quint_test(
    ${name}
    verify ${file} --main=${module} --init=start --${kind}=${promise} --backend=tlc
    # Each check starts a server, and ctest runs several at once.
    --server-endpoint=localhost:${next_port}
  )
  set_tests_properties(
    ${name}
    PROPERTIES
      # The exit code does not tell a violation from a mistake in the model.
      PASS_REGULAR_EXPRESSION "\\[${result}\\]"
  )
  math(EXPR next_port "${next_port} + 1")
  set(next_port ${next_port} PARENT_SCOPE)
endfunction()

# Checks allPromisesHold, which has all promises of a module about its states.
macro(add_state_check file module result)
  add_promise_check(${module}.states ${file} ${module} allPromisesHold ${result})
endmacro()

# The layers. Each one is proved alone, in the file with its name and _promises. The files
# with _refinement compare a real model with its simple one.
# promises.qnt is about all layers together.
add_examples(store_test.qnt store_test)
add_state_check(store_promises.qnt store_clients ok)
add_state_check(store_promises.qnt store_keys ok)
add_state_check(tree_promises.qnt tree_shards ok)
add_state_check(tree_promises.qnt tree_levels ok)
add_state_check(tree_promises.qnt tree_deep ok)
add_state_check(tree_promises.qnt tree_five_levels ok)
add_state_check(tree_promises.qnt tree_processes ok)
add_state_check(tree_promises.qnt tree_five ok)
add_state_check(tree_promises.qnt tree_all ok)
add_state_check(tree_promises.qnt tree_groups ok)
add_state_check(tree_refinement.qnt tree_table_five ok)
add_state_check(tree_refinement.qnt tree_table_all ok)
add_state_check(tree_refinement.qnt tree_table_shards ok)
add_state_check(tree_refinement.qnt tree_table_levels ok)
add_promise_check(tree_ends.moves_end tree_promises.qnt tree_ends everyMoveEnds ok)
add_promise_check(
  tree_ends.members_can_change tree_promises.qnt tree_ends
  everyGroupGetsToChangeMembers ok
)
add_state_check(raft_promises.qnt raft_four ok)
add_state_check(raft_promises.qnt raft_five ok)
add_state_check(raft_promises.qnt raft_joins ok)
add_state_check(raft_promises.qnt raft_joins_entries ok)
add_state_check(raft_promises.qnt raft_joins_five ok)
add_state_check(transaction_promises.qnt transaction_clients ok)
add_state_check(transaction_promises.qnt transaction_give_up ok)
add_state_check(transaction_promises.qnt transaction_moves ok)
add_state_check(transaction_promises.qnt transaction_leaders ok)
add_state_check(transaction_promises.qnt transaction_splits ok)
add_state_check(transaction_promises.qnt transaction_levels ok)
add_state_check(transaction_promises.qnt transaction_shards ok)
add_state_check(transaction_refinement.qnt refinement_clients ok)
add_state_check(transaction_refinement.qnt refinement_give_up ok)
add_state_check(transaction_refinement.qnt refinement_moves ok)
add_state_check(transaction_refinement.qnt refinement_leaders ok)
add_state_check(transaction_refinement.qnt refinement_splits ok)
add_state_check(transaction_refinement.qnt refinement_levels ok)
add_state_check(transaction_refinement.qnt refinement_shards ok)
add_state_check(messages_promises.qnt messages_groups ok)
add_state_check(messages_promises.qnt messages_keys ok)
add_state_check(messages_promises.qnt messages_moves ok)
add_state_check(messages_promises.qnt messages_end ok)
add_promise_check(
  messages_end.moves_end messages_promises.qnt messages_end everyMoveEnds ok
)
add_promise_check(
  messages_end_groups.moves_end messages_promises.qnt messages_end_groups everyMoveEnds ok
)
add_state_check(joining_promises.qnt joining_groups ok)
add_state_check(joining_promises.qnt joining_again ok)
add_state_check(joining_promises.qnt joining_processes ok)
add_promise_check(
  joining_groups.nobody_waits joining_promises.qnt joining_groups
  noProcessWaitsForever ok
)
add_promise_check(
  joining_processes.nobody_waits joining_promises.qnt joining_processes
  noProcessWaitsForever ok
)

# The big model, on the simple models of the layers.
add_state_check(promises.qnt promises_clients ok)
add_state_check(promises.qnt promises_groups ok)
add_state_check(promises.qnt promises_splits ok)
add_state_check(promises.qnt promises_merges ok)
add_state_check(promises.qnt promises_shards ok)
add_state_check(promises.qnt promises_beside ok)
add_promise_check(
  promises_answers.answers promises.qnt promises_answers
  everyClientGetsAnAnswer ok
)

include(broken_rules.cmake)

# What clients can build on the store. The second one of each pair breaks a rule for them.
add_state_check(store_test.qnt on_call_watched ok)
add_state_check(store_test.qnt on_call_unwatched violation)
add_state_check(store_test.qnt moving_item_snapshot ok)
add_state_check(store_test.qnt moving_item_now violation)
add_state_check(store_test.qnt job_queue_watched ok)
add_state_check(store_test.qnt job_queue_unwatched violation)
add_state_check(store_test.qnt drop_table_range ok)
add_state_check(store_test.qnt drop_table_keys violation)
