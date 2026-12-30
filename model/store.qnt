// The store as its users see it: one state, changed by one write transaction at
// a time. It has no shards, copies, versions, or messages.
module store {
  import data.* from "./data"

  var state: State

  action init = state' = Map()

  // A write transaction can change any keys. All its changes happen, or none.
  action commit(changes: Changes): bool = all {
    changes.keys() != Set(),
    state' = apply(state, changes),
  }
}
