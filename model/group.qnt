// GROUP: one process group, seen from outside.
//
// Simple model. It is the contract of a group with everyone who calls it. For each call,
// it says what must be true before, and what is true after. It does not say how this is
// done. transaction_refinement.qnt proves that a real group in transaction.qnt keeps this
// contract.
//
// THE STORY
//
// A group has some shards. For the keys of these shards, it is a store as in store.qnt,
// and each transaction runs on one shard. The group can also release, receive, split, and
// merge its shards. If a shard goes away or changes, all transactions on it are aborted.
//
// WHO CALLS IT
//
//   clients                  begin, read, commit, and status, see kalanjiyam.qnt
//   the groups that move,    release, receive, split, and merge. kalanjiyam.qnt uses
//   split, or merge shards   these too.
//   the tree in route.qnt    updates of ROUTE entries
//
// WHAT HAPPENS WITHOUT A CALL: a running transaction can abort at any time.
module group {
  import pezhai.* from "./pezhai"
  import store.* from "./store"

  // ===== 1. WHAT A CALLER CAN SEE =====

  type Group = {
    shards: Set[KeyRange],
    // The content of these shards, and all transactions that ever began in this group.
    store: Store,
  }

  // ===== 2. THE CALLS OF CLIENTS =====
  //
  // As in store.qnt, a call that is not allowed changes nothing.

  // --- BEGIN ---
  //
  // BEFORE  The group has the shard, and the id is new.
  // AFTER   As in store.qnt. The transaction can use all keys of the shard.

  pure def groupCanBegin(group: Group, id: TransactionId, shard: KeyRange): bool =
    group.shards.contains(shard) and canBegin(group.store, id)

  pure def groupAfterBegin(group: Group, id: TransactionId, shard: KeyRange): Group =
    if (not(groupCanBegin(group, id, shard))) group
    else { ...group, store: storeAfterBegin(group.store, id, shard) }

  // --- READ, STATUS ---
  //
  // As in store.qnt: contentSeenBy(group.store, id), and statusIn(group.store, id).

  // --- COMMIT ---
  //
  // BEFORE, AFTER  As in store.qnt.

  pure def groupAfterCommit(
    group: Group, id: TransactionId, request: CommitRequest
  ): Group = { ...group, store: storeAfterCommit(group.store, id, request) }

  // --- ABORT ---
  //
  // As in store.qnt, also without a call.

  pure def groupAfterAbort(group: Group, ids: Set[TransactionId]): Group =
    { ...group, store: storeAfterAbort(group.store, ids) }

  // ===== 3. THE CALLS ABOUT SHARDS =====

  // Part of the calls below: some shards go away, others come, and all transactions on
  // those that go away are aborted. The content stays the same.
  pure def groupAfterShardChange(
    group: Group, oldShards: Set[KeyRange], newShards: Set[KeyRange]
  ): Group = {
    val running = group.store.runningTransactions
    val interruptedIds =
      running.keys().filter(id => oldShards.contains(running.get(id).allowedRange))
    {
      shards: group.shards.exclude(oldShards).union(newShards),
      store: storeAfterAbort(group.store, interruptedIds),
    }
  }

  // The group after this batch was written.
  pure def groupWithBatch(group: Group, batch: WriteBatch): Group = {
    val newContent = contentAfterBatch(group.store.content, batch)
    { ...group, store: { ...group.store, content: newContent } }
  }

  // --- RELEASE ---
  //
  // BEFORE  The group has the shard.
  // AFTER   The shard and its content are gone. The caller gets this content:
  //         contentInRange(group.store.content, shard), from before the call.

  pure def groupCanRelease(group: Group, shard: KeyRange): bool =
    group.shards.contains(shard)

  pure def groupAfterRelease(group: Group, shard: KeyRange): Group =
    if (not(groupCanRelease(group, shard))) group
    else groupWithBatch(
      groupAfterShardChange(group, Set(shard), Set()), batchThatDeletes(Set(shard)))

  // --- RECEIVE ---
  //
  // BEFORE  The group has none of the keys of the shard, and the content has no others.
  // AFTER   It has the shard, with exactly this content.

  pure def groupCanReceive(
    group: Group, shard: KeyRange, shardContent: KeyValues
  ): bool = and {
    group.shards.forall(other => rangesShareNoKey(shard, other)),
    shardContent.keys().forall(key => rangeHasKey(shard, key)),
  }

  pure def groupAfterReceive(
    group: Group, shard: KeyRange, shardContent: KeyValues
  ): Group =
    if (not(groupCanReceive(group, shard, shardContent))) group
    else groupWithBatch(
      groupAfterShardChange(group, Set(), Set(shard)), batchThatPuts(shardContent))

  // --- SPLIT ---
  //
  // BEFORE  The group has the shard, and both parts have at least one key.
  // AFTER   It has two shards in place of this one. The second one starts with the key.

  pure def groupCanSplit(group: Group, shard: KeyRange, key: Key): bool =
    group.shards.contains(shard) and shard.begin < key and key < shard.end

  pure def groupAfterSplit(group: Group, shard: KeyRange, key: Key): Group =
    if (not(groupCanSplit(group, shard, key))) group
    else groupAfterShardChange(group, Set(shard),
      Set({ begin: shard.begin, end: key }, { begin: key, end: shard.end }))

  // --- MERGE ---
  //
  // BEFORE  The group has both shards, and the second one starts where the first ends.
  // AFTER   It has one shard in place of these two.

  pure def groupCanMerge(group: Group, first: KeyRange, second: KeyRange): bool =
    Set(first, second).subseteq(group.shards) and first.end == second.begin

  pure def groupAfterMerge(group: Group, first: KeyRange, second: KeyRange): Group =
    if (not(groupCanMerge(group, first, second))) group
    else groupAfterShardChange(group, Set(first, second),
      Set({ begin: first.begin, end: second.end }))

  // --- UPDATE ROUTE ENTRIES ---
  //
  // BEFORE  The group has the shards with these keys.
  // AFTER   It has these entries. For a transaction, this is like a write of another one.
  //
  // When the tree gets one more level, the group receives a shard and updates the entries
  // above it. This is one call: nobody sees the group in between. The same is true for
  // one level less, with a release.

  pure def groupCanUpdateRoutes(group: Group, newEntries: KeyValues): bool =
    newEntries.keys().forall(key =>
      group.shards.exists(shard => rangeHasKey(shard, key)))

  pure def groupAfterRouteUpdate(group: Group, newEntries: KeyValues): Group =
    if (not(groupCanUpdateRoutes(group, newEntries))) group
    else groupWithBatch(group, batchThatPuts(newEntries))
}
