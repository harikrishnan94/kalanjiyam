// The store as its users see it: one state, changed by one write transaction at
// a time. It has no shards, copies, versions, or messages.
module store {
  import data.* from "./data"
  import token.* from "./token"
  import write.* from "./write"

  var state: State

  action init = initWith(Map())
  action initWith(first: State): bool = all { state' = first, noTokens }

  // A client reads these ranges in one step, to decide on a write. It gets
  // their contents and a token for them.
  action readForUpdate(id: TokenId, ranges: Set[Range]): bool = all {
    grantToken(id, ranges),
    state' = state,
  }

  action expire(id: TokenId): bool = all { expireToken(id), state' = state }

  // A write takes effect in one step, between when the client sends it and when
  // it gets the answer. So writes are strictly serializable. All changes happen,
  // or none.
  action commit(write: Write): bool = all {
    write.changes.keys() != Set(),
    canCommit(state, write),
    state' = apply(state, write.changes),
    endTokensFor(write.changes.keys()),
  }

  // The client can read again and send a new write.
  action reject(write: Write): bool = all {
    not(canCommit(state, write)),
    state' = state,
    keepTokens,
  }
}
