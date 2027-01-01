// CLIENTS: what the clients ask for in the proofs.
//
// Only for the proofs. store_promises.qnt, transaction_promises.qnt, and promises.qnt use
// it. The checker tries each of these requests, so there are as few as possible.
module clients {
  import pezhai.* from "./pezhai"
  import store.* from "./store"

  // Each client writes its own value. So a proof can tell whose write it is.
  pure val VALUE_OF_CLIENT = Map(1 -> "a", 2 -> "b", 3 -> "c", 4 -> "d")

  // The requests that the checker tries for one client. A real client could send others:
  // for example, none of these puts two keys. Some use keys that the transaction may not
  // use, and one is empty (NO_REQUEST), to show that the store refuses them.
  pure def possibleRequests(allKeys: KeyRange, value: Value): Set[CommitRequest] = {
    val singleKeyRanges = keysInRange(allKeys).map(key => singleKeyRange(key))
    // Puts one key, deletes one key, or deletes all keys.
    val putsOneKey = keysInRange(allKeys).map(key => batchThatPuts(Map(key -> value)))
    val deletesOneRange = singleKeyRanges.union(Set(allKeys))
      .map(keyRange => batchThatDeletes(Set(keyRange)))
    // Writes nothing, or deletes all keys and puts the first one. With only one key,
    // these would show nothing new.
    val deletesAllPutsFirst =
      { rangesToDelete: Set(allKeys), valuesToPut: Map(allKeys.begin -> value) }
    val moreBatches =
      if (singleKeyRanges.size() == 1) Set() else Set(EMPTY_BATCH, deletesAllPutsFirst)
    val batches = putsOneKey.union(deletesOneRange).union(moreBatches)
    // Every set of keys that a client can watch, from none to all.
    val watchedChoices = singleKeyRanges.powerset()
    // Like two loops, one inside the other: each batch with each choice of watched keys.
    tuples(batches, watchedChoices)
      .map(((batch, watched)) => { batch: batch, watchedRanges: watched })
  }
}
