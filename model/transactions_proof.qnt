// Proof for transactions.qnt: it acts like group.qnt. The sizes are at the end.
module transactions_promises {
  import pezhai.* from "./pezhai"
  import log.* from "./log"
  import store.* from "./store"
  import clients.* from "./clients"
  import group.* from "./group"
  import transactions.* from "./transactions"

  const CLIENTS: int
  const KEYS: Range
  // The checker needs an end to these: how many new leaders there are after the first
  // one, and how often the shards change.
  const LEADERS: int
  const CHANGES: int

  pure val FIRST = KEYS.keysIn().mapBy(_ => "first")
  // What a shard holds when it comes from another group. It has no other keys, so old
  // content that comes back would show.
  pure def moved(shard: Range): State = Map(shard.begin -> "moved")

  // What the group looked like one step before, and how many entries were committed.
  var last: Group
  var lastCommitted: int
  // What the client of each transaction has asked for.
  var sent: TransactionId -> Request
  var changed: int

  // The simple group that this looks like. A transaction has asked for its changes there
  // once its write is in the list.
  def whole: Group = {
    val ids = opened.keys()
    val running = ids.filter(id => isRunning(id))
    val committed = ids.filter(id => isCommitted(id))
    {
      content: log.committedOnes().contentAfter(),
      running: running.mapBy(id => {
        scope: opened.get(id).shard,
        seen: opened.get(id).seen,
        asked: if (log.entries.hasWrite(id)) sent.get(id) else NOTHING,
      }),
      committed: committed,
      aborted: ids.exclude(running).exclude(committed),
    }
  }

  // Each step is one of the store, or a shard gets the content that came for it.
  val actsLikeTheGroup = last.isStep(whole) or and {
    log.committed > lastCommitted and log.entries[lastCommitted].ends == Set(),
    log.entries[lastCommitted].starts.exists(shard =>
      last.isFree(shard) and whole == last.fill(shard, moved(shard))),
  }
  // A transaction runs only while the group serves its shard. cluster.qnt needs this:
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
    log.entries.hasWrite(id) or opened.get(id).term == log.term)
  // Each change of the shards finds them as it expects. No two shards share a key, and a
  // split or a merge keeps all keys.
  val shardsFit = log.entries.indices().forall(i => {
    val e = log.entries[i]
    val before = log.entries.slice(0, i).shardsAfter()
    and {
      e.ends.subseteq(before),
      before.exclude(e.ends).forall(old =>
        e.starts.forall(new => old.keysIn().intersect(new.keysIn()) == Set())),
      e.ends == Set() or e.starts == Set() or
        e.ends.map(s => s.keysIn()).flatten() == e.starts.map(s => s.keysIn()).flatten(),
    }
  })
  val safe = and {
    actsLikeTheGroup, runsOnlyInItsShard, writesAreAsSent, newLeaderAborts, shardsFit
  }

  // The group has all keys in one shard.
  action start = all {
    log' = startLog([{ id: 0, changes: puts(FIRST), ends: Set(), starts: Set(KEYS) }]),
    opened' = Map(),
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
        any { commits, all { log.term <= LEADERS, newLeader } },
        sent' = sent,
        changed' = changed,
      },
      all { changed < CHANGES, shardsChange, sent' = sent, changed' = changed + 1 },
    },
  }
  action clientsAct = any {
    {
      // It also tries numbers that are not new.
      nondet id = 1.to(opened.keys().size() + 1).oneOf()
      all { id <= CLIENTS, begins(id), sent' = sent }
    },
    {
      nondet id = opened.keys().oneOf()
      nondet request = KEYS.requests(VALUES.get(id)).oneOf()
      any {
        all { asks(id, request), sent' = sent.put(id, request) },
        all { ends(id), sent' = sent },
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
    } }
  }
}

// The proofs. Each one goes through every case for its numbers.

// 4 clients on 1 key, and 2 new leaders.
module transactions_clients {
  import transactions_promises(
    CLIENTS = 4, KEYS = { begin: 1, end: 2 }, LEADERS = 2, CHANGES = 0).*
}

// 4 clients on 1 key, 1 new leader, and the group can give up the shard.
module transactions_give_up {
  import transactions_promises(
    CLIENTS = 4, KEYS = { begin: 1, end: 2 }, LEADERS = 1, CHANGES = 1).*
}

// 3 clients on 1 key, and 1 new leader. The shard can go away and come back.
module transactions_moves {
  import transactions_promises(
    CLIENTS = 3, KEYS = { begin: 1, end: 2 }, LEADERS = 1, CHANGES = 2).*
}

// 2 clients on 1 key, 3 new leaders, and 3 changes of the shard.
module transactions_leaders {
  import transactions_promises(
    CLIENTS = 2, KEYS = { begin: 1, end: 2 }, LEADERS = 3, CHANGES = 3).*
}

// 2 clients on 2 keys, in one or two shards, and 1 new leader.
module transactions_splits {
  import transactions_promises(
    CLIENTS = 2, KEYS = { begin: 1, end: 3 }, LEADERS = 1, CHANGES = 2).*
}

// 1 client on 3 keys, 1 new leader, and 4 changes of the shards.
module transactions_shards {
  import transactions_promises(
    CLIENTS = 1, KEYS = { begin: 1, end: 4 }, LEADERS = 1, CHANGES = 4).*
}
