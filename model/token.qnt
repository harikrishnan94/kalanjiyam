// A token stands for ranges that a client has read. It is good only while no
// commit has written to them. This is how load-linked and store-conditional work
// on a processor.
module token {
  import data.* from "./data"

  type TokenId = int

  // The tokens that are still good, and what each one covers.
  var tokens: TokenId -> Set[Range]

  action noTokens = tokens' = Map()
  action keepTokens = tokens' = tokens

  action grantToken(id: TokenId, ranges: Set[Range]): bool = all {
    not(tokens.keys().contains(id)),
    tokens' = tokens.put(id, ranges),
  }

  // Can happen at any time. It stands for the timeout of the token, and for a
  // server that lost track of it.
  action expireToken(id: TokenId): bool = all {
    tokens.keys().contains(id),
    tokens' = tokens.keys().exclude(Set(id)).mapBy(t => tokens.get(t)),
  }

  // A write to a key ends the token even if the value stays the same.
  action endTokensFor(changed: Set[Key]): bool =
    tokens' = tokens.keys()
      .filter(t => tokens.get(t).forall(r => changed.forall(k => not(r.covers(k)))))
      .mapBy(t => tokens.get(t))
}
