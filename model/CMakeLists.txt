find_program(NPM npm REQUIRED)

# Quint, in the version that package-lock.json names.
set(quint_installed ${CMAKE_CURRENT_SOURCE_DIR}/node_modules/.package-lock.json)
add_custom_command(
  OUTPUT ${quint_installed}
  COMMAND ${NPM} ci --no-audit --no-fund
  DEPENDS package.json package-lock.json
  WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
  VERBATIM
)
add_custom_target(quint ALL DEPENDS ${quint_installed})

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
  # The shards are random, so each example runs many times.
  add_quint_test(
    ${module}.examples
    test ${file} --main=${module} --backend=typescript --max-samples=100
  )
endfunction()

# Goes through every state that a module can reach. The result is "ok" if the promise is
# true in all of them, or "violation" if it must not be.
set(next_port 8900)
function(add_promise_check name file module promise result)
  # Only this promise is about what happens in the end, and not about each state.
  if(promise STREQUAL "movesEnd")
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

# Checks safe, which has all promises of a module.
macro(add_state_check file module result)
  add_promise_check(${module}.states ${file} ${module} safe ${result})
endmacro()

add_state_check(promises.qnt promises_clients ok)
add_state_check(promises.qnt promises_leaders ok)
add_state_check(promises.qnt promises_five ok)
add_state_check(promises.qnt promises_processes ok)
add_state_check(promises.qnt promises_keys ok)
add_state_check(promises.qnt promises_splits_leaders ok)
add_state_check(promises.qnt promises_shards ok)
add_state_check(promises.qnt promises_moves ok)
add_state_check(promises.qnt promises_moves_leaders ok)
add_state_check(promises.qnt promises_moves_new_leaders ok)
add_state_check(promises.qnt promises_moves_processes ok)
add_state_check(promises.qnt promises_moves_both ok)
add_state_check(promises.qnt promises_moves_levels ok)
add_state_check(promises.qnt promises_splits ok)
add_state_check(promises.qnt promises_splits_moves_leaders ok)
add_state_check(tree_promises.qnt tree_shards ok)
add_state_check(tree_promises.qnt tree_levels ok)
add_state_check(tree_promises.qnt tree_deep ok)
add_state_check(tree_promises.qnt tree_processes ok)
add_state_check(tree_promises.qnt tree_all ok)
add_promise_check(tree_all.moves_end tree_promises.qnt tree_all movesEnd ok)
include(broken_rules.cmake)

add_examples(store_test.qnt all_or_nothing)
add_state_check(store_test.qnt all_or_nothing ok)
add_state_check(store_test.qnt on_call_tracked ok)
add_state_check(store_test.qnt on_call_untracked violation)
add_state_check(store_test.qnt moving_item_snapshot ok)
add_state_check(store_test.qnt moving_item_now violation)
add_state_check(store_test.qnt job_queue_watched ok)
add_state_check(store_test.qnt job_queue_unwatched violation)
add_state_check(store_test.qnt drop_table_range ok)
add_state_check(store_test.qnt drop_table_keys violation)
add_state_check(store_test.qnt password_majority ok)
add_state_check(store_test.qnt password_read_alone violation)
add_state_check(store_test.qnt password_write_alone violation)
