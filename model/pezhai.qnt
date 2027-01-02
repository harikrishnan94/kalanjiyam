// PEZHAI: the storage engine of one process.
//
// Simple model. It has no proof, because known designs already do what it says. Most
// other files use its types: keys, ranges, and batches of writes.
//
// THE STORY
//
// Each process keeps a copy of every shard of its group in Pezhai. A shard is a range of
// keys, and each key has a value. A transaction writes one batch: first it deletes
// ranges, and then it puts values.
//
//   content before    1 -> "a", 2 -> "b", 3 -> "c"
//   batch             delete the keys from 1 up to 3, but not 3. Then put 2 -> "z".
//   content after     2 -> "z", 3 -> "c"
//
// TAKEN AS TRUE, because designs such as B-trees and LSM trees do it:
//
// - It finds all keys in a range, in order.
// - It writes a whole batch or nothing, also when the process stops in the middle.
// - It still has what it stored when the process comes back.
// - It can still read an older state while a transaction needs it.
module pezhai {

  // ===== 1. WHAT THE DATA LOOKS LIKE =====

  // A process is one running program of the cluster. Here it is only a number.
  type Process = int

  // Only the order of the keys matters, and nothing about the values.
  type Key = int
  type Value = str
  type KeyValues = Key -> Value

  // All keys from begin up to, but not including, end.
  type KeyRange = { begin: Key, end: Key }

  // Everything that one transaction writes. It deletes the ranges first. So a batch can
  // replace a range by new values.
  type WriteBatch = { rangesToDelete: Set[KeyRange], valuesToPut: KeyValues }

  // ===== 2. RANGES =====

  pure def singleKeyRange(key: Key): KeyRange = { begin: key, end: key + 1 }

  pure def rangeHasKey(keyRange: KeyRange, key: Key): bool =
    keyRange.begin <= key and key < keyRange.end

  pure def rangeContains(outer: KeyRange, inner: KeyRange): bool =
    outer.begin <= inner.begin and inner.end <= outer.end

  pure def rangesShareNoKey(one: KeyRange, other: KeyRange): bool =
    one.end <= other.begin or other.end <= one.begin

  // All keys that can be in this range, also those that have no value.
  pure def keysInRange(keyRange: KeyRange): Set[Key] = keyRange.begin.to(keyRange.end - 1)

  // ===== 3. CONTENT: keys with their values =====

  // The part of the content that is in this range.
  pure def contentInRange(content: KeyValues, keyRange: KeyRange): KeyValues = {
    val wantedKeys = content.keys().filter(key => rangeHasKey(keyRange, key))
    wantedKeys.mapBy(key => content.get(key))
  }

  // Whether the range has the same keys and values in both contents.
  pure def rangeIsUnchanged(keyRange: KeyRange, before: KeyValues, now: KeyValues): bool =
    contentInRange(before, keyRange) == contentInRange(now, keyRange)

  // The next two work for any map.

  // The same map without this key.
  pure def mapWithoutKey(anyMap: a -> b, key: a): a -> b =
    anyMap.keys().exclude(Set(key)).mapBy(k => anyMap.get(k))

  // Both maps in one. If both have a key, the value of the second one counts.
  pure def mergeMaps(first: a -> b, second: a -> b): a -> b =
    first.keys().union(second.keys()).mapBy(key =>
      if (second.keys().contains(key)) second.get(key) else first.get(key))

  // ===== 4. BATCHES: how the content changes =====

  pure def batchThatPuts(values: KeyValues): WriteBatch =
    { rangesToDelete: Set(), valuesToPut: values }
  pure def batchThatDeletes(ranges: Set[KeyRange]): WriteBatch =
    { rangesToDelete: ranges, valuesToPut: Map() }
  pure val EMPTY_BATCH: WriteBatch = { rangesToDelete: Set(), valuesToPut: Map() }

  // The content after this batch was written.
  pure def contentAfterBatch(content: KeyValues, batch: WriteBatch): KeyValues = {
    val remainingKeys = content.keys().filter(key =>
      not(batch.rangesToDelete.exists(keyRange => rangeHasKey(keyRange, key))))
    mergeMaps(remainingKeys.mapBy(key => content.get(key)), batch.valuesToPut)
  }

  // All these contents together. The caller must make sure that no key is in two of them.
  pure def mergeContents(contents: Set[KeyValues]): KeyValues =
    // Starts with an empty map, and adds one content after the other.
    contents.fold(Map(), (merged, content) => mergeMaps(merged, content))
}
