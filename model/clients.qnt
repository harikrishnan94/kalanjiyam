// CLIENTS: what the clients ask for in the proofs.
//
// Only for the proofs: store_promises.qnt, both proofs of the transactions, and
// promises.qnt. The checker tries each of these requests, so there are as few as
// possible.
module clients {
  import pezhai.* from "./pezhai"
  import store.* from "./store"

  // Each client writes its own value. So a proof can tell whose write it is.
  pure val VALUE_OF_CLIENT = Map(1 -> "a", 2 -> "b", 3 -> "c", 4 -> "d")

  // The requests that the checker tries for one client. A real client could send others.
  // Some use keys that the transaction may not use, to show that the store refuses them.
  // One writes nothing and watches nothing.
  pure def possibleRequests(allKeys: KeyRange, value: Value): Set[CommitRequest] = {
    val singleKeyRanges = keysInRange(allKeys).map(key => singleKeyRange(key))
    val firstKey = allKeys.begin
    // Puts one key, or deletes one key.
    val putsOneKey = keysInRange(allKeys).map(key => batchThatPuts(Map(key -> value)))
    val deletesOneKey = singleKeyRanges.map(keyRange => batchThatDeletes(Set(keyRange)))
    // Puts all keys, deletes all keys and puts the first one, or writes nothing. With
    // only one key, these would show nothing new.
    val putsAllKeys = batchThatPuts(keysInRange(allKeys).mapBy(_ => value))
    val deletesAllPutsFirst =
      { rangesToDelete: Set(allKeys), valuesToPut: Map(firstKey -> value) }
    val moreBatches =
      if (singleKeyRanges.size() == 1) Set()
      else Set(putsAllKeys, deletesAllPutsFirst, EMPTY_BATCH)
    val batches = putsOneKey.union(deletesOneKey).union(moreBatches)
    // Every set of keys that a client can watch, from none to all. Each key is a range of
    // its own. Only for all keys, one range has all of them, and the first key is beside
    // it. So a proof notices if a store does not check each range, or each key in it.
    val watchedChoices = singleKeyRanges.powerset().exclude(Set(singleKeyRanges))
      .union(Set(Set(singleKeyRange(firstKey), allKeys)))
    // Like two loops, one inside the other: each batch with each choice of watched keys.
    tuples(batches, watchedChoices)
      .map(((batch, watched)) => { batch: batch, watchedRanges: watched })
  }
}
