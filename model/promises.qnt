// What the model proves about the data. Clients do anything that they can. At any time,
// the groups change their leaders, processes join and leave, and shards move, split, and
// merge. Each promise must hold in every state that this leads to. kalanjiyam.qnt says
// what this takes as true. The proofs are at the end, and say which of this they have
// together.
module promises {
  import pezhai.* from "./pezhai"
  import raft.* from "./raft"
  import route.* from "./route"
  import transaction.* from "./transaction"
  import kalanjiyam.* from "./kalanjiyam"

  const LAYOUT: Layout
  // These can join a group.
  const FREE: Set[Process]
  // Each client has one transaction. So this many clients can work at the same time.
  const CLIENTS: int
  // The checker needs an end to this. All groups together get at most this many new
  // leaders, after the first ones.
  const NEW_LEADERS: int
  // The same for how often shards move. They split and merge any number of times.
  const MOVES: int

  // Each client writes its own value, so a state shows whose writes it has.
  pure val VALUES = Map(1 -> "a", 2 -> "b", 3 -> "c", 4 -> "d")
  pure val FIRST = LAYOUT.keys().map(g => LAYOUT.get(g).shards).flatten()
    .map(s => s.range.keysIn()).flatten().mapBy(_ => "first")

  // Only for the proof. What each client knows about its transaction:
  type Client = {
    shard: Shard,
    // What the shard had to hold when the transaction started.
    seen: State,
    changes: Changes,
    // What the write depends on.
    watched: Set[Range],
  }
  var clients: TransactionId -> Client
  // What the clients have learned so far.
  var answered: GroupId -> List[Write]
  var aborted: Set[TransactionId]
  // What the store must hold after all writes that they know to be committed.
  var expected: State
  var moves: int

  // The places in the list of the writes that clients sent.
  pure def fromClients(writes: List[Write]): Set[int] =
    writes.indices().filter(i => writes[i].id != 0)
  pure def startsWith(writes: List[Write], first: List[Write]): bool =
    writes.length() >= first.length() and writes.slice(0, first.length()) == first

  // Transactions.

  // A write that commits makes all of its changes, once. Any other makes none.
  val allOrNothing = {
    val places = groups.keys().map(g =>
      committed(g).fromClients().map(i => (g, i))).flatten()
    val ids = places.map(((g, i)) => committed(g)[i].id)
    and {
      ids.size() == places.size(),
      places.forall(((g, i)) =>
        committed(g)[i].changes == clients.get(committed(g)[i].id).changes),
    }
  }

  // All reads of a transaction see one moment. It has every write that was answered
  // before the transaction started, and nothing later.
  val oneMoment = transactions.keys().forall(id =>
    contents(id, clients.get(id).shard.range) == clients.get(id).seen)

  // A transaction commits only if all that it depends on is still the same. So it is as
  // if the whole transaction ran at that moment, alone.
  val stillTrue = groups.keys().forall(g => {
    val writes = committed(g)
    writes.fromClients().forall(i => {
      val client = clients.get(writes[i].id)
      client.watched.forall(r =>
        writes.slice(0, i).after().within(r) == client.seen.within(r))
    })
  })

  // A client that learns that its transaction is committed or aborted can rely on it.
  // No committed write gets lost or moves to another place in the order. This does not
  // say when an answer comes.
  val answersStay = and {
    1.to(nextTransaction - 1).forall(id => (statusOf(id) == Committed) ==
      groups.keys().exists(g => committed(g).has(id))),
    aborted.forall(id => statusOf(id) == Aborted),
    groups.keys().forall(g => committed(g).startsWith(answered.get(g))),
  }

  // Shards.

  // The store holds what the committed writes made, and nothing else. No write gets lost,
  // and none comes back, when shards move, split, or merge. The clients must first have
  // learned of the last write.
  val nothingIsLost = isNews or state == expected

  // Copies.

  // A process that serves its group has every committed write, and so does every process
  // that can become the leader.
  val leaderHasAll = groups.keys().forall(g => {
    val copies = copiesOf(g)
    copies.keys().forall(p => copies.leads(p) or copies.voters(p) != Set() implies
      copies.get(p).writes.startsWith(committed(g)))
  })

  // All ROUTE entries that a caller can get from a group, or from outside for the root.
  // Each one comes with a key that it is for. The root has every key.
  def routeEntries: Set[(Key, Entry)] =
    groups.keys().map(g => shardsOf(g).map(s => {
      val entries = groups.get(g).shards.get(s)
      entries.keys().map(k => (k, entries.get(k)))
    }).flatten()).flatten().union(FIRST.keys().map(k => (k, root)))
  // The groups that have the shard of this entry. During a move, these can be two.
  def groupsWith(key: Key, entry: Entry): Set[GroupId] =
    groups.keys().filter(g =>
      groups.get(g).shards.keys().withKey(key).exists(s => s.level == entry.level))

  // Less than half of the processes of a group can be lost for good. The others can
  // choose a leader. For each entry, there is a group with its shard, and every majority
  // of this group has a process that the entry names. So a caller can find one that is
  // not lost, and that has voted for this leader.
  val processesCanBeLost = and {
    groups.keys().forall(g => {
      val copies = copiesOf(g)
      copies.keys().powerset().filter(lost => 2 * lost.size() < copies.keys().size())
        .forall(lost => copies.keys().exists(p =>
          copies.voters(p).exists(v => v.intersect(lost) == Set())))
    }),
    routeEntries.forall(((key, entry)) => groupsWith(key, entry).exists(g =>
      copiesOf(g).keys().powerset().filter(most => copiesOf(g).isMajority(most))
        .forall(most => entry.processes.intersect(most) != Set()))),
  }

  // A caller that asks the processes in a ROUTE entry, and each leader that they name,
  // reaches the leader of a group with the shard of this entry. So if all of them answer,
  // it need not ask any process twice.
  val leaderIsFound = routeEntries.forall(((key, entry)) =>
    groupsWith(key, entry).exists(g => copiesOf(g).leadTo(entry.processes)))

  val safe = and {
    allOrNothing, oneMoment, stillTrue, answersStay, nothingIsLost,
    leaderHasAll, processesCanBeLost, leaderIsFound,
  }

  action start = all {
    initWith(LAYOUT, FIRST),
    clients' = Map(),
    answered' = LAYOUT.keys().mapBy(_ => []),
    aborted' = Set(),
    expected' = FIRST,
    moves' = 0,
  }

  action keepAnswers = all {
    answered' = answered,
    aborted' = aborted,
    expected' = expected,
  }
  action keepClients = all { clients' = clients, keepAnswers, moves' = moves }
  action setClient(id: TransactionId, client: Client): bool = all {
    clients' = clients.put(id, client),
    keepAnswers,
    moves' = moves,
  }

  // The clients learn every answer as soon as there is one. If they learned it later,
  // they could rely on less.
  def newAborted: Set[TransactionId] =
    1.to(nextTransaction - 1).filter(id => statusOf(id) == Aborted)
  def isNews: bool =
    newAborted != aborted or
      groups.keys().exists(g => committed(g) != answered.get(g))
  action learn = all {
    unchanged,
    // The proof needs nothing more from a client that is aborted and can no longer read.
    clients' = clients.keys().filter(id => isOpen(id) or not(newAborted.contains(id)))
      .mapBy(id => clients.get(id)),
    answered' = groups.keys().mapBy(g => committed(g)),
    aborted' = newAborted,
    expected' = groups.keys().fold(expected, (sum, g) => {
      val new = committed(g).slice(answered.get(g).length(), committed(g).length())
      new.foldl(sum, (some, w) => if (w.id == 0) some else some.apply(w.changes))
    }),
    moves' = moves,
  }

  // A client that only reads is one that never writes.
  action begin = {
    nondet s = shards.filter(s => s.level == 0).oneOf()
    all {
      nextTransaction <= CLIENTS,
      beginReadWrite(s.range.begin),
      setClient(nextTransaction, {
        shard: s, seen: expected.within(s.range), changes: puts(Map()), watched: Set(),
      }),
    }
  }

  // A read changes nothing that another client can see. So it makes no difference when a
  // client reads, or if it reads more than its write depends on.
  def unread: Set[TransactionId] =
    transactions.keys().filter(id => readSetOf(id) == Set())
  action readAll = {
    nondet id = unread.oneOf()
    all { read(id, clients.get(id).shard.range), keepClients }
  }

  // Clients that started at the same moment differ only in their number. So it is enough
  // if the first of them goes on.
  def canGoOn: Set[TransactionId] = transactions.keys().filter(id =>
    not(1.to(id - 1).exists(other => isOpen(other)
      and transactions.get(other) == transactions.get(id)
      and clients.get(other) == clients.get(id))))

  action writeAny = {
    nondet id = canGoOn.oneOf()
    val client = clients.get(id)
    val r = client.shard.range
    val first = only(r.begin)
    val last = only(r.end - 1)
    val value = VALUES.get(id)
    nondet changes = Set(
      puts(Map(first.begin -> value)),
      puts(Map(last.begin -> value)),
      // In a shard with one key, this does the same as the others.
      if (first == last) puts(Map(first.begin -> value))
      else { removes: Set(r), puts: Map(last.begin -> value) },
    ).oneOf()
    nondet watched = Set(Set(), Set(first), Set(last), Set(r)).oneOf()
    all {
      writeWatching(id, changes, watched),
      setClient(id, { ...client, changes: changes, watched: watched }),
    }
  }

  // A client that got no answer sends its write again.
  action writeAgain = {
    nondet id = clients.keys().exclude(transactions.keys()).oneOf()
    all { write(id, clients.get(id).changes), keepClients }
  }

  action endAny = {
    nondet id = canGoOn.oneOf()
    all { endTransaction(id), keepClients }
  }

  action startLeaderAny = all {
    newLeaders < NEW_LEADERS,
    startLeader,
    keepClients,
  }

  action changeProcesses = {
    nondet group = groups.keys().oneOf()
    nondet process = FREE.union(copiesOf(group).keys()).oneOf()
    all {
      FREE != Set(),
      any { join(group, process), leave(group, process) },
      keepClients,
    }
  }

  action startMove = {
    nondet shard = shards.oneOf()
    nondet group = groups.keys().oneOf()
    all {
      moves < MOVES,
      giveUp(shard, group),
      clients' = clients,
      keepAnswers,
      moves' = moves + 1,
    }
  }

  action step =
    if (isNews) learn
    else if (unread != Set()) readAll
    else any {
      begin, writeAny, writeAgain, endAny, startLeaderAny, changeProcesses, startMove,
      all { any { copyWrites, rearrange }, keepClients },
    }
}

// The proofs. Each one goes through every case for its numbers. Nothing checks larger
// numbers. broken_rules.cmake shows that they notice mistakes. To run only one of them,
// after cmake --workflow model:
//
//   ctest --preset model -R promises_shards

// One group, and no moves.

// 4 clients in a group of 4 processes. A write needs 3 of the 4, so it can also be on 2
// and still wait. The group changes its leader once.
module promises_clients {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  import promises(
    LAYOUT = Map(1 -> { processes: [1, 2, 3, 4], shards: Set(leaf(only(1))) }),
    FREE = Set(), CLIENTS = 4, NEW_LEADERS = 1, MOVES = 0
  ).*
}

// The same with fewer clients, but the group changes its leader up to three times.
module promises_leaders {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  import promises(
    LAYOUT = Map(1 -> { processes: [1, 2, 3, 4], shards: Set(leaf(only(1))) }),
    FREE = Set(), CLIENTS = 2, NEW_LEADERS = 3, MOVES = 0
  ).*
}

// 5 processes, so two of them can miss writes.
module promises_five {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  import promises(
    LAYOUT = Map(1 -> { processes: [1, 2, 3, 4, 5], shards: Set(leaf(only(1))) }),
    FREE = Set(), CLIENTS = 2, NEW_LEADERS = 1, MOVES = 0
  ).*
}

// A group of 1 to 4 processes. They leave and join again any number of times.
module promises_processes {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  import promises(
    LAYOUT = Map(1 -> { processes: [1, 2, 3], shards: Set(leaf(only(1))) }),
    FREE = 1.to(4), CLIENTS = 2, NEW_LEADERS = 1, MOVES = 0
  ).*
}

// 4 clients that change one or both keys of a shard, and depend on one, both, or none.
module promises_keys {
  import route.* from "./route"
  import promises(
    LAYOUT = Map(1 -> { processes: [1], shards: Set(leaf({ begin: 1, end: 3 })) }),
    FREE = Set(), CLIENTS = 4, NEW_LEADERS = 0, MOVES = 0
  ).*
}

// 2 clients on 2 keys, and 3 processes that change their leader once. The keys are in one
// shard or in two, which split and merge any number of times. An old leader does not know
// of this, and can still have a write that waits.
module promises_splits_leaders {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  pure val KEYS = { begin: 1, end: 3 }
  import promises(
    LAYOUT = Map(1 -> {
      processes: [1, 2, 3], shards: Set(leaf(KEYS), { level: 1, range: KEYS })
    }),
    FREE = Set(), CLIENTS = 2, NEW_LEADERS = 1, MOVES = 0
  ).*
}

// Two groups. If shards move, the root is in the first group and stays there.

// 4 clients on 4 leaf shards. Each group has 2 processes and 2 of these shards.
module promises_shards {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  pure val KEYS = { begin: 1, end: 5 }
  import promises(
    LAYOUT = Map(
      1 -> {
        processes: [1, 2],
        shards: Set(leaf(only(1)), leaf(only(3)), { level: 1, range: KEYS })
      },
      2 -> { processes: [3, 4], shards: Set(leaf(only(2)), leaf(only(4))) }),
    FREE = Set(), CLIENTS = 4, NEW_LEADERS = 0, MOVES = 0
  ).*
}

// 4 clients on 1 shard, and 4 processes. The shard moves up to 2 times, so it can also
// come back. One of the groups changes its leader once.
module promises_moves {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  import promises(
    LAYOUT = Map(
      1 -> {
        processes: [1, 2], shards: Set(leaf(only(1)), { level: 1, range: only(1) })
      },
      2 -> { processes: [3, 4], shards: Set() }),
    FREE = Set(), CLIENTS = 4, NEW_LEADERS = 1, MOVES = 2
  ).*
}

// The same with fewer clients, but 3 processes in each group. So one of them can miss
// writes and moves, and still think that it leads.
module promises_moves_leaders {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  import promises(
    LAYOUT = Map(
      1 -> {
        processes: [1, 2, 3], shards: Set(leaf(only(1)), { level: 1, range: only(1) })
      },
      2 -> { processes: [4, 5, 6], shards: Set() }),
    FREE = Set(), CLIENTS = 2, NEW_LEADERS = 1, MOVES = 2
  ).*
}

// The same with 1 client, but both groups can change their leader. So a move can have an
// old leader on both sides.
module promises_moves_new_leaders {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  import promises(
    LAYOUT = Map(
      1 -> {
        processes: [1, 2, 3], shards: Set(leaf(only(1)), { level: 1, range: only(1) })
      },
      2 -> { processes: [4, 5, 6], shards: Set() }),
    FREE = Set(), CLIENTS = 1, NEW_LEADERS = 2, MOVES = 2
  ).*
}

// 2 clients. The shard moves once, and any of the 4 processes leave their group and join
// the same or the other one.
module promises_moves_processes {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  import promises(
    LAYOUT = Map(
      1 -> {
        processes: [1, 2], shards: Set(leaf(only(1)), { level: 1, range: only(1) })
      },
      2 -> { processes: [3], shards: Set() }),
    FREE = 1.to(4), CLIENTS = 2, NEW_LEADERS = 1, MOVES = 1
  ).*
}

// 2 clients, and a leaf shard in each group. Both can move, also at the same time.
module promises_moves_both {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  pure val KEYS = { begin: 1, end: 3 }
  import promises(
    LAYOUT = Map(
      1 -> { processes: [1, 2], shards: Set(leaf(only(1)), { level: 1, range: KEYS }) },
      2 -> { processes: [3, 4], shards: Set(leaf(only(2))) }),
    FREE = Set(), CLIENTS = 2, NEW_LEADERS = 0, MOVES = 2
  ).*
}

// 3 clients, and a level between the root and the leaf. The two lower shards move, up to
// 3 times together.
module promises_moves_levels {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  import promises(
    LAYOUT = Map(
      1 -> {
        processes: [1], shards: 0.to(2).map(level => { level: level, range: only(1) })
      },
      2 -> { processes: [2], shards: Set() }),
    FREE = Set(), CLIENTS = 3, NEW_LEADERS = 0, MOVES = 3
  ).*
}

// 2 clients on 2 keys. The keys are in one shard or in two, which split and merge any
// number of times, and move up to 3 times.
module promises_splits {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  pure val KEYS = { begin: 1, end: 3 }
  import promises(
    LAYOUT = Map(
      1 -> { processes: [1], shards: Set(leaf(KEYS), { level: 1, range: KEYS }) },
      2 -> { processes: [2], shards: Set() }),
    FREE = Set(), CLIENTS = 2, NEW_LEADERS = 0, MOVES = 3
  ).*
}

// The same with 1 client, but the first group has 3 processes and changes its leader. So
// an old leader can still have a transaction on a shard that has split and moved.
module promises_splits_moves_leaders {
  import pezhai.* from "./pezhai"
  import route.* from "./route"
  pure val KEYS = { begin: 1, end: 3 }
  import promises(
    LAYOUT = Map(
      1 -> { processes: [1, 2, 3], shards: Set(leaf(KEYS), { level: 1, range: KEYS }) },
      2 -> { processes: [4], shards: Set() }),
    FREE = Set(), CLIENTS = 1, NEW_LEADERS = 1, MOVES = 2
  ).*
}
