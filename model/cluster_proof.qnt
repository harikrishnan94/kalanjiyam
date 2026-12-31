// Proof for cluster.qnt: it acts like store.qnt, and every client gets an answer. The
// sizes are at the end.
//
// store_proof.qnt proves what a client can rely on in that store. So all of it is also
// true here.
module cluster_promises {
  import pezhai.* from "./pezhai"
  import store.* from "./store"
  import clients.* from "./clients"
  import group.* from "./group"
  import owners.* from "./owners"
  import cluster.* from "./cluster"

  // Each client has one transaction. A client with two is the same as two clients.
  const CLIENTS: int
  const KEYS: Range
  const GROUPS: int
  // The keys that each client can want.
  const WANTED: TransactionId -> Set[Key]

  // What all groups together looked like one step before.
  var last: Store
  // What a client has sent in the last step. If it was another step, the id is 0.
  var sent: { id: TransactionId, request: Request }

  // The simple store that all groups together look like.
  def whole: Store = {
    val every = groups.keys().map(g => groups.get(g))
    {
      content: combine(owners.keys().map(s =>
        groups.get(owners.get(s).has).content.within(s))),
      running: every.fold(Map(), (sum, group) =>
        group.running.keys().fold(sum, (some, id) =>
          some.put(id, group.running.get(id)))),
      committed: every.map(group => group.committed).flatten(),
      aborted: every.map(group => group.aborted).flatten(),
    }
  }

  // No write gets lost or comes back, and no client can tell that there are shards.
  val actsLikeOneStore = last.isStep(whole)
  val everyKeyHasOneShard = KEYS.keysIn().forall(k =>
    owners.keys().filter(s => s.covers(k)).size() == 1)
  // While a shard is on its way, neither of its two groups has a transaction on it. So
  // its content stays as it is, and the new group can take its time to copy it.
  val nothingRunsThere = owners.keys().exclude(owners.served()).forall(s =>
    Set(owners.get(s).has, owners.get(s).gets).forall(g => groups.get(g).isFree(s)))
  // The group gets what the client has sent, and nothing else. actsLikeOneStore shows
  // that this stays so until the transaction commits.
  val requestsAreAsSent =
    sent.id == 0 or whole.running.get(sent.id).asked == sent.request
  // A client can always learn the status, and it is right.
  val statusIsRight = startedIn.keys().forall(id => and {
    (status(id) == Running) == whole.running.keys().contains(id),
    (status(id) == Committed) == whole.committed.contains(id),
    (status(id) == Aborted) == whole.aborted.contains(id),
  })
  // finding_proof.qnt compares its steps with isChange and not with the steps here. So
  // isChange must refuse what these can never do.
  val isChangeIsRight = {
    def agrees(new, allowed) = owners.isChange(new) == (new == owners or allowed)
    owners.keys().forall(s => and {
      agrees(owners.takeOver(s), owners.canTakeOver(s)),
      groups.keys().forall(g => agrees(owners.giveUp(s, g), owners.canGiveUp(s, g))),
      s.keysIn().forall(k => agrees(owners.split(s, k), owners.canSplit(s, k))),
      owners.keys().exclude(Set(s)).forall(second =>
        agrees(owners.merge(s, second), owners.canMerge(s, second))),
    })
  }
  val safe = and {
    actsLikeOneStore, everyKeyHasOneShard, nothingRunsThere, requestsAreAsSent,
    statusIsRight, isChangeIsRight,
  }

  // Every client can start its transaction at some time, and then it gets an answer. The
  // transaction is committed or aborted, or it can only abort, because something that it
  // depends on has changed. The shards can move, split, and merge all the time meanwhile.
  // This takes as true that each move ends, as finding_proof.qnt and messages_proof.qnt
  // show. It does not take as true that anything aborts. So a store that waits for a
  // timeout, although it could commit, does not pass.
  temporal everyoneGetsAnAnswer = and {
    strongFair(all { observes, starting }, (owners, groups, startedIn)),
    KEYS.keysIn().forall(key =>
      strongFair(all { observes, arriving(key) }, (owners, groups, startedIn))),
    1.to(CLIENTS).forall(id =>
      strongFair(goesOn(id), (owners, groups, startedIn))),
  } implies 1.to(CLIENTS).forall(id => eventually(
    startedIn.keys().contains(id) and (status(id) != Running or
      (whole.running.get(id).asked != NOTHING and not(whole.canCommit(id))))))

  pure val FIRST = KEYS.keysIn().mapBy(_ => "first")

  // The first group has all keys. Every other start comes from this one.
  action start = all {
    owners' = Map(KEYS -> { has: 1, gets: 1 }),
    groups' = 1.to(GROUPS).mapBy(g => holding(if (g == 1) FIRST else Map())),
    startedIn' = Map(),
    last' = holding(FIRST),
    sent' = { id: 0, request: NOTHING },
  }
  action step = any {
    {
      nondet id = startedIn.keys().oneOf()
      goesOn(id)
    },
    all {
      observes,
      any {
        starting,
        {
          nondet id = startedIn.keys().oneOf()
          aborts(id)
        },
        {
          nondet key = KEYS.keysIn().oneOf()
          arriving(key)
        },
        {
          nondet shard = owners.keys().oneOf()
          any {
            {
              nondet new = groups.keys().oneOf()
              givesUp(shard, new)
            },
            {
              nondet key = shard.keysIn().oneOf()
              splits(shard, key)
            },
            {
              nondet second = owners.keys().oneOf()
              merges(shard, second)
            },
          }
        },
      },
    },
  }
  action observes = all { last' = whole, sent' = { id: 0, request: NOTHING } }
  // Which client starts first makes no difference, so they start in their order.
  action starting = {
    val id = startedIn.keys().size() + 1
    all {
      id <= CLIENTS,
      {
        nondet key = WANTED.get(id).oneOf()
        starts(id, key)
      },
    }
  }
  action arriving(key: Key): bool = {
    nondet shard = owners.keys().filter(s => s.covers(key)).oneOf()
    takesOver(shard)
  }
  // The client asks for its changes, and the group commits them.
  action goesOn(id: TransactionId): bool = all {
    startedIn.keys().contains(id),
    status(id) == Running,
    last' = whole,
    any {
      {
        nondet request = KEYS.requests(VALUES.get(id)).oneOf()
        all { asks(id, request), sent' = { id: id, request: request } }
      },
      all { commits(id), sent' = { id: 0, request: NOTHING } },
    },
  }
}

// The proofs. Each one goes through every case for its numbers.

// 4 clients on one shard that moves between 3 groups.
module cluster_clients {
  import cluster_promises(
    CLIENTS = 4, KEYS = { begin: 1, end: 2 }, GROUPS = 3,
    WANTED = 1.to(4).mapBy(_ => Set(1))).*
}

// 3 clients on one shard that moves between 4 groups.
module cluster_groups {
  import cluster_promises(
    CLIENTS = 3, KEYS = { begin: 1, end: 2 }, GROUPS = 4,
    WANTED = 1.to(3).mapBy(_ => Set(1))).*
}

// 2 clients on 2 keys, in one or two shards that move between 3 groups.
module cluster_splits {
  import cluster_promises(
    CLIENTS = 2, KEYS = { begin: 1, end: 3 }, GROUPS = 3,
    WANTED = 1.to(2).mapBy(_ => 1.to(2))).*
}

// 1 client on 3 keys, in up to three shards that move between 2 groups. With fewer keys,
// there is never a shard between two others.
module cluster_merges {
  import cluster_promises(
    CLIENTS = 1, KEYS = { begin: 1, end: 4 }, GROUPS = 2,
    WANTED = Map(1 -> 1.to(3))).*
}

// 1 client on 4 keys, in up to 4 shards that move between 2 groups.
module cluster_shards {
  import cluster_promises(
    CLIENTS = 1, KEYS = { begin: 1, end: 5 }, GROUPS = 2,
    WANTED = Map(1 -> 1.to(4))).*
}

// 2 clients on 2 keys, in one or two shards that move between 2 groups. Only this one
// shows that every client gets an answer.
module cluster_answers {
  import cluster_promises(
    CLIENTS = 2, KEYS = { begin: 1, end: 3 }, GROUPS = 2,
    WANTED = Map(1 -> Set(2), 2 -> Set(1))).*
}

// 2 clients on 3 keys, in up to three shards of one group. So a client can go on beside
// two shards that merge.
module cluster_beside {
  import cluster_promises(
    CLIENTS = 2, KEYS = { begin: 1, end: 4 }, GROUPS = 1,
    WANTED = 1.to(2).mapBy(_ => 1.to(3))).*
}
