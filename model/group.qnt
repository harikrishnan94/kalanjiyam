// GROUP: one process group, seen from outside.
//
// Simple model. kalanjiyam.qnt uses it. transaction_promises.qnt proves that a real group
// in transaction.qnt acts like this.
//
// THE STORY
//
// A process group is a store. Its transactions use only the keys of its shards, and they
// work as store.qnt says. But a group can also change its content without a client: it
// receives a shard from another group, and it writes ROUTE entries.
module group {
  import pezhai.* from "./pezhai"
  import store.* from "./store"

  // The content can also have old keys of a shard that the group has released. No
  // transaction can use them.
  type Group = Store

  // Whether no running transaction can use a key in this range.
  pure def noTransactionUsesRange(group: Group, keyRange: KeyRange): bool =
    group.runningTransactions.keys().forall(id => {
      val allowedRange = group.runningTransactions.get(id).allowedRange
      keysInRange(keyRange).forall(key => not(rangeHasKey(allowedRange, key)))
    })

  // The group after the content of a shard has arrived. It replaces old content in this
  // range. No running transaction may use the range, or its snapshot would be wrong. This
  // function does not check that. The proofs do, with noTransactionUsesRange.
  pure def groupAfterReceivingShard(
    group: Group, shard: KeyRange, shardContent: KeyValues
  ): Group = {
    val batch = { rangesToDelete: Set(shard), valuesToPut: shardContent }
    { ...group, content: contentAfterBatch(group.content, batch) }
  }

  // The group after it has written something itself, for example its ROUTE entries. Only
  // transaction_promises.qnt uses this, because kalanjiyam.qnt has no ROUTE entries. For
  // clients, this is like the write of another transaction.
  pure def groupAfterOwnWrite(group: Group, batch: WriteBatch): Group =
    { ...group, content: contentAfterBatch(group.content, batch) }
}
