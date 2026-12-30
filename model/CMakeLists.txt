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
  # The shards and the order of the nodes are random, so each example runs many times.
  add_quint_test(
    ${module}.examples
    test ${file} --main=${module} --backend=typescript --max-samples=100
  )
endfunction()

# Goes through every state that a module can reach. The result is "ok" if safe is
# true in all of them, or "violation" for a module that must break it.
set(next_port 8900)
function(add_state_check file module result)
  add_quint_test(
    ${module}.states
    verify ${file} --main=${module} --init=start --invariant=safe --backend=tlc
    # Each check starts a server, and ctest runs several at once.
    --server-endpoint=localhost:${next_port}
  )
  set_tests_properties(
    ${module}.states
    PROPERTIES
      # The exit code does not tell a violation from a mistake in the model.
      PASS_REGULAR_EXPRESSION "\\[${result}\\]"
  )
  math(EXPR next_port "${next_port} + 1")
  set(next_port ${next_port} PARENT_SCOPE)
endfunction()

add_examples(store_test.qnt all_or_nothing_locked)
add_state_check(store_test.qnt all_or_nothing_locked ok)
add_state_check(store_test.qnt all_or_nothing_unlocked violation)
add_state_check(store_test.qnt on_call_tracked ok)
add_state_check(store_test.qnt on_call_untracked violation)
add_state_check(store_test.qnt moving_item_snapshot ok)
add_state_check(store_test.qnt moving_item_now violation)
add_state_check(store_test.qnt job_queue_watched ok)
add_state_check(store_test.qnt job_queue_unwatched violation)
add_state_check(store_test.qnt drop_table_range ok)
add_state_check(store_test.qnt drop_table_keys violation)
