// Proof for transaction.qnt: it acts like group.qnt. The sizes are at the end.
module transaction_promises {
  import pezhai.* from "./pezhai"
  import log.* from "./log"
  import store.* from "./store"
  import clients.* from "./clients"
  import group.* from "./group"
  import transaction.* from "./transaction"

  const CLIENTS: int
  const KEYS: Range
  // The checker needs an end to these: how many new leaders there are after the first
  // one, and how often the shards change.
  const NEW_LEADERS: int
  const CHANGES: int
  // Whether the changes include those of ROUTE entries and levels.
  const LEVELS: bool

  pure val FIRST = KEYS.keysIn().mapBy(_ => "first")
  // What a shard holds when it comes from another group. It has no other keys, so old
  // content that comes back would show.
  pure def moved(shard: Range): State = Map(shard.begin -> "moved")
  // One ROUTE entry that changes in a higher shard.
  pure def routed(key: Key): State = Map(key -> "routed")

  // What the group looked like one step before, and how many entries were committed.
  var last: Group
  var lastCommitted: int
  // What the client of each transaction has asked for.
  var sent: TransactionId -> Request
  var changed: int

  // The simple group that this looks like. A transaction has asked for its changes there
  // once its write is in the list.
  def whole: Group = {
    val ids = transactions.keys()
    val running = ids.filter(id => isRunning(id))
    val committed = ids.filter(id => isCommitted(id))
    {
      content: log.committedOnes().contentAfter(),
      running: running.mapBy(id => {
        scope: transactions.get(id).shard,
        seen: transactions.get(id).seen,
        asked: if (log.entries.hasWrite(id)) sent.get(id) else NOTHING,
      }),
      committed: committed,
      aborted: ids.exclude(running).exclude(committed),
    }
  }

  // Each step is one of the store, or the group itself changes what it holds.
  val actsLikeTheGroup = last.isStep(whole) or (log.committed > lastCommitted and {
    val entry = log.entries[lastCommitted]
    // A shard gets the content that came for it.
    def starts(old) = entry.ends == Set() and entry.starts.exists(shard =>
      old.isFree(shard) and whole == old.fill(shard, moved(shard)))
    // A ROUTE entry changes. In the same step, a shard can start or end.
    val routes = KEYS.keysIn().exists(key => {
      val new = last.write(puts(routed(key)))
      starts(new) or (entry.starts == Set() and whole == new)
    })
    starts(last) or (LEVELS and routes)
  })
  // A transaction runs only while the group serves its shard. kalanjiyam.qnt needs this:
  // once the group has given up a shard, nothing changes there.
  val runsOnlyInItsShard = whole.running.keys().forall(id =>
    log.committedOnes().shardsAfter().contains(whole.running.get(id).scope))
  // The list has what the client has sent, and nothing else.
  val writesAreAsSent = log.entries.indices().forall(i => {
    val e = log.entries[i]
    e.id == 0 or e.changes == sent.get(e.id).changes
  })
  // A new leader ends all transactions that have not sent their write. Safety does not
  // need this. But a client must not wait for something that can never happen.
  val newLeaderAborts = whole.running.keys().forall(id =>
    log.entries.hasWrite(id) or transactions.get(id).term == log.term)
  // Each change of the shards finds them as it expects. No two shards share a key, and a
  // split or a merge keeps all keys. Nothing changes a key that is in no shard. So once
  // the group has given up a shard, it no longer changes it.
  val shardsFit = log.entries.indices().forall(i => {
    val e = log.entries[i]
    val before = log.entries.slice(0, i).shardsAfter()
    and {
      e.ends.subseteq(before),
      before.exclude(e.ends).forall(old =>
        e.starts.forall(new => old.keysIn().intersect(new.keysIn()) == Set())),
      e.ends == Set() or e.starts == Set() or
        e.ends.map(s => s.keysIn()).flatten() == e.starts.map(s => s.keysIn()).flatten(),
      e.changes.removes.map(r => r.keysIn()).flatten().union(e.changes.puts.keys())
        .subseteq(before.exclude(e.ends).union(e.starts).map(s => s.keysIn()).flatten()),
    }
  })
  val safe = and {
    actsLikeTheGroup, runsOnlyInItsShard, writesAreAsSent, newLeaderAborts, shardsFit
  }

  // The group has all keys in one shard.
  action start = all {
    log' = startLog([{ id: 0, changes: puts(FIRST), ends: Set(), starts: Set(KEYS) }]),
    transactions' = Map(),
    last' = holding(FIRST),
    lastCommitted' = 1,
    sent' = Map(),
    changed' = 0,
  }
  action step = all {
    last' = whole,
    lastCommitted' = log.committed,
    any {
      all { clientsAct, changed' = changed },
      all {
        any { commits, all { log.term <= NEW_LEADERS, startLeader } },
        sent' = sent,
        changed' = changed,
      },
      all { changed < CHANGES, shardsChange, sent' = sent, changed' = changed + 1 },
    },
  }
  action clientsAct = any {
    {
      // It also tries numbers that are not new.
      nondet id = 1.to(transactions.keys().size() + 1).oneOf()
      all { id <= CLIENTS, begins(id), sent' = sent }
    },
    {
      nondet id = transactions.keys().oneOf()
      nondet request = KEYS.requests(VALUES.get(id)).oneOf()
      any {
        all { asks(id, request), sent' = sent.put(id, request) },
        all { endTransaction(id), sent' = sent },
      }
    },
  }
  action shardsChange = {
    nondet begin = KEYS.keysIn().oneOf()
    nondet end = KEYS.keysIn().map(k => k + 1).oneOf()
    nondet key = KEYS.keysIn().oneOf()
    val shard = { begin: begin, end: end }
    all { begin < end, any {
      giveUp(shard),
      takeOver(shard, moved(shard)),
      split(shard, key),
      merge({ begin: begin, end: key }, { begin: key, end: end }),
      all { LEVELS, levelsChange(shard, key) },
    } }
  }
  // Any shard can stand for a higher one here, because the rules are the same for all.
  action levelsChange(shard: Range, key: Key): bool =
    if (shard.covers(key)) updateRoute(routed(key))
    else any {
      addLevel(shard, moved(shard), routed(key)),
      removeLevel(shard, routed(key)),
    }
}

// The proofs. Each one goes through every case for its numbers.

// 4 clients on 1 key, and 2 new leaders.
module transaction_clients {
  import transaction_promises(CLIENTS = 4, KEYS = { begin: 1, end: 2 },
    NEW_LEADERS = 2, CHANGES = 0, LEVELS = false).*
}

// 4 clients on 1 key, 1 new leader, and the group can give up the shard.
module transaction_give_up {
  import transaction_promises(CLIENTS = 4, KEYS = { begin: 1, end: 2 },
    NEW_LEADERS = 1, CHANGES = 1, LEVELS = false).*
}

// 3 clients on 1 key, and 1 new leader. The shard can go away and come back.
module transaction_moves {
  import transaction_promises(CLIENTS = 3, KEYS = { begin: 1, end: 2 },
    NEW_LEADERS = 1, CHANGES = 2, LEVELS = false).*
}

// 2 clients on 1 key, 3 new leaders, and 3 changes of the shard.
module transaction_leaders {
  import transaction_promises(CLIENTS = 2, KEYS = { begin: 1, end: 2 },
    NEW_LEADERS = 3, CHANGES = 3, LEVELS = false).*
}

// 2 clients on 2 keys, in one or two shards, 1 new leader, and 2 changes. These can also
// be ROUTE entries that change, and levels that come and go.
module transaction_splits {
  import transaction_promises(CLIENTS = 2, KEYS = { begin: 1, end: 3 },
    NEW_LEADERS = 1, CHANGES = 2, LEVELS = true).*
}

// The same with 1 client on 3 keys, and 3 changes.
module transaction_levels {
  import transaction_promises(CLIENTS = 1, KEYS = { begin: 1, end: 4 },
    NEW_LEADERS = 1, CHANGES = 3, LEVELS = true).*
}

// 1 client on 3 keys, 1 new leader, and 4 changes of the shards.
module transaction_shards {
  import transaction_promises(CLIENTS = 1, KEYS = { begin: 1, end: 4 },
    NEW_LEADERS = 1, CHANGES = 4, LEVELS = false).*
}
