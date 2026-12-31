// Simple model: which group has each shard. tree_promises.qnt proves that the real way to
// find a key acts like this.
//
// The simplest table of which group has each leaf shard. It is always right, and everyone
// sees it. kalanjiyam.qnt uses it, and its proof shows that the data stays right for
// every order of these steps. So nothing that happens while callers find keys can harm
// the data.
module owners {
  import pezhai.* from "./pezhai"

  type GroupId = int
  // The first group has the present content. If the second one is the same, the group
  // serves the shard. If not, the shard is on its way there, and clients must wait.
  type Owner = { has: GroupId, gets: GroupId }
  type Owners = Range -> Owner

  pure def served(owners: Owners): Set[Range] =
    owners.keys().filter(s => owners.get(s).has == owners.get(s).gets)

  // The steps, and when each one is allowed. The data stays right even without some of
  // these conditions. But a move that has started must end before the next change.
  pure def canGiveUp(owners: Owners, shard: Range, new: GroupId): bool =
    owners.served().contains(shard) and owners.get(shard).has != new
  pure def giveUp(owners: Owners, shard: Range, new: GroupId): Owners =
    owners.setBy(shard, owner => { ...owner, gets: new })
  pure def canTakeOver(owners: Owners, shard: Range): bool =
    not(owners.served().contains(shard))
  pure def takeOver(owners: Owners, shard: Range): Owners =
    owners.setBy(shard, owner => { ...owner, has: owner.gets })
  pure def canSplit(owners: Owners, shard: Range, key: Key): bool =
    owners.served().contains(shard) and shard.begin < key and key < shard.end
  pure def split(owners: Owners, shard: Range, key: Key): Owners =
    owners.without(shard)
      .put({ begin: shard.begin, end: key }, owners.get(shard))
      .put({ begin: key, end: shard.end }, owners.get(shard))
  pure def canMerge(owners: Owners, first: Range, second: Range): bool = and {
    owners.served().contains(first),
    first.end == second.begin and owners.get(first) == owners.get(second),
  }
  pure def merge(owners: Owners, first: Range, second: Range): Owners =
    owners.without(first).without(second)
      .put({ begin: first.begin, end: second.end }, owners.get(first))

  // Whether the table can get from the old state to the new one in one step, or stays as
  // it is.
  pure def isChange(old: Owners, new: Owners): bool = or {
    new == old,
    old.keys().exists(s => or {
      old.canTakeOver(s) and new == old.takeOver(s),
      new.keys().contains(s) and old.canGiveUp(s, new.get(s).gets) and
        new == old.giveUp(s, new.get(s).gets),
      s.keysIn().exists(k => old.canSplit(s, k) and new == old.split(s, k)),
      old.keys().exists(second =>
        old.canMerge(s, second) and new == old.merge(s, second)),
    }),
  }
}
