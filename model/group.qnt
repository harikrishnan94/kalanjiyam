// Simple model: one process group. transactions_proof.qnt proves that a real group acts
// like this.
//
// A group is a store with the keys of its shards. So transactions work here as store.qnt
// says. But a group can do one more thing, which a client never sees: it gets the content
// of a shard from another group.
module group {
  import pezhai.* from "./pezhai"
  import store.* from "./store"

  // It can also still have old content of shards that it had before.
  type Group = Store

  // Whether no transaction uses a key in this range.
  pure def isFree(group: Group, r: Range): bool = group.running.keys().forall(id =>
    r.keysIn().forall(k => not(group.running.get(id).scope.covers(k))))

  // The content for the range is now this. Only while the range is free.
  pure def fill(group: Group, r: Range, content: State): Group = { ...group,
    content: group.content.apply({ removes: Set(r), puts: content }) }
}
