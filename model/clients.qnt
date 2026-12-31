// What clients ask for in the proofs of the store and of the shards.
module clients {
  import pezhai.* from "./pezhai"
  import store.* from "./store"

  // What one client can ask for. Its value is its own. It also tries keys that its
  // transaction may not use.
  pure def requests(r: Range, value: Value): Set[Request] = {
    val each = r.keysIn().map(k => only(k))
    val some = r.keysIn().map(k => puts(Map(k -> value)))
      .union(each.union(Set(r)).map(part => removes(Set(part))))
    // With one key, these would show nothing new: a client that asks for nothing, that
    // changes nothing, or that removes all keys and puts one of them.
    val more = if (each.size() == 1) Set()
      else Set(puts(Map()), { removes: Set(r), puts: Map(r.begin -> value) })
    tuples(some.union(more), each.powerset())
      .map(((c, w)) => { changes: c, watched: w })
  }
  pure val VALUES = Map(1 -> "a", 2 -> "b", 3 -> "c", 4 -> "d")
}
