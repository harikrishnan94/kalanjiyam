// The store as its users see it: one state, changed by one write transaction at
// a time. It has no shards, copies, versions, or messages.
module store {
  import data.* from "./data"
  import write.* from "./write"

  var state: State

  action init = state' = Map()

  // A write takes effect in one step, between when the client sends it and when
  // it gets the answer. So writes are strictly serializable. All changes happen,
  // or none.
  action commit(write: Write): bool = all {
    write.changes.keys() != Set(),
    canCommit(state, write),
    state' = apply(state, write.changes),
  }

  // Something that the write expects is not true. The client can read again.
  action reject(write: Write): bool = all {
    not(canCommit(state, write)),
    state' = state,
  }
}
