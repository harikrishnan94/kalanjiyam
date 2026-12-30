// Checks that the rules in kalanjiyam_client.qnt give clients what they need.
// client_api.sh runs every module here.

// Rules that one request shows.
module examples {
  import kalanjiyam_client.* from "../api/kalanjiyam_client"

  pure val ALL = { begin: FIRST_KEY, end: NO_END }
  pure def writeOf(id: int, conditions: List[Condition], mutations: List[Mutation]): Write =
    { id: id, commitBy: 1, conditions: conditions, mutations: mutations }

  // Expects that this is the only answer the write can get.
  action expectAnswer(write: Write, answer: WriteAnswer): bool = all {
    assert(writeAnswers(write) == Set(answer)),
    answerWrite(write, answer),
  }
  action check(condition: bool): bool = all {
    assert(condition),
    now' = now,
    history' = history,
    longReads' = longReads,
    uploads' = uploads,
    decided' = decided,
  }

  run emptyClusterHasAVersionTest = newCluster.then(check(readAnswers(0) == Set(ReadAt(1))))

  run mutationsSeeEarlierOnesTest = newCluster
    .then(expectAnswer(
      writeOf(1, [], [Put({ key: 1, value: Number(5) }), Put({ key: 2, value: Bytes("old") })]),
      Committed({ version: 2, sums: [] })))
    .then(expectAnswer(
      writeOf(2, [], [
        Add({ key: 1, delta: 2 }),
        Add({ key: 1, delta: 3 }),
        DeleteRange({ begin: 2, end: NO_END }),
        Put({ key: 3, value: Bytes("new") }),
        Add({ key: 4, delta: -1 }),
      ]),
      Committed({ version: 3, sums: [7, 10, -1] })))
    .then(check(and {
      lookup(3, 1) == Found({ value: Number(10), version: 3 }),
      keysIn(3, ALL, false) == [1, 3, 4],
      keysIn(3, ALL, true) == [4, 3, 1],
      // The older snapshot is still the same.
      keysIn(2, ALL, false) == [1, 2],
    }))

  run failedWriteChangesNothingTest = newCluster
    .then(expectAnswer(
      writeOf(1, [], [Put({ key: 1, value: Bytes("text") })]),
      Committed({ version: 2, sums: [] })))
    .then(expectAnswer(
      writeOf(2, [], [Put({ key: 2, value: Bytes("lost") }), Add({ key: 1, delta: 1 })]),
      ConditionFailed(Set(OnMutation(1)))))
    .then(expectAnswer(
      writeOf(3, [], [Add({ key: 3, delta: MAX_NUMBER }), Add({ key: 3, delta: 1 })]),
      ConditionFailed(Set(OnMutation(1)))))
    .then(check(latest == 2))

  run conditionsTest = newCluster
    .then(expectAnswer(
      writeOf(1, [VersionIs({ key: 1, version: 0 }), RangeEmpty(ALL)],
        [Put({ key: 1, value: Bytes("a") })]),
      Committed({ version: 2, sums: [] })))
    .then(check(and {
      holds(VersionIs({ key: 1, version: 2 })),
      not(holds(VersionIs({ key: 1, version: 0 }))),
      holds(Exists(1)),
      not(holds(Exists(2))),
      holds(ValueIs({ key: 1, value: Bytes("a") })),
      not(holds(ValueIs({ key: 1, value: Bytes("b") }))),
      not(holds(ValueIs({ key: 2, value: Bytes("a") }))),
      not(holds(RangeEmpty(only(1)))),
      not(holds(RangeUnchanged({ range: only(1), since: 1 }))),
      holds(RangeUnchanged({ range: only(1), since: 2 })),
      holds(RangeUnchanged({ range: only(2), since: 1 })),
    }))

  run deleteThatFindsNothingTest = newCluster
    .then(expectAnswer(writeOf(1, [], [Delete(1)]), Committed({ version: 2, sums: [] })))
    .then(check(
      writeAnswers(writeOf(2, [RangeUnchanged({ range: only(1), since: 1 })], [Delete(2)]))
        == Set(Committed({ version: 3, sums: [] }), ConditionFailed(Set(OnCondition(0))))))

  run invalidRequestsTest = newCluster
    .then(check(and {
      readAnswers(2) == Set(ReadInvalid),
      writeAnswers(writeOf(1, [], [])) == Set(WriteInvalid),
      writeAnswers(writeOf(1, [], [DeleteRange(ALL)])) == Set(WriteInvalid),
      writeAnswers({ ...writeOf(1, [], [Delete(1)]), commitBy: MAX_COMMIT_AHEAD + 1 })
        == Set(WriteInvalid),
      writeAnswers(writeOf(1, [RangeUnchanged({ range: ALL, since: 2 })], [Delete(1)]))
        == Set(WriteInvalid),
    }))

  // Version 1 stops being the latest one at once, and version 2 never does.
  pure def overwrite(id: int): Write = { ...writeOf(id, [], [Delete(1)]), commitBy: 3 }
  run snapshotExpiresTest = newCluster
    .then(answerWrite(overwrite(1), Committed({ version: 2, sums: [] })))
    .then(advanceClock)
    .then(check(readAnswers(1) == Set(ReadAt(1))))
    .then(advanceClock)
    .then(check(and {
      readAnswers(1) == Set(ReadAt(1), ReadVersionTooOld),
      readAnswers(2) == Set(ReadAt(2)),
      writeAnswers({
        ...overwrite(2),
        conditions: [RangeUnchanged({ range: only(2), since: 1 })]
      }) == Set(Committed({ version: 3, sums: [] }), WriteVersionTooOld),
    }))

  run beginReadKeepsTheSnapshotTest = newCluster
    .then(beginRead(3))
    .then(answerWrite(overwrite(1), Committed({ version: 2, sums: [] })))
    .then(3.reps(_ => advanceClock))
    .then(check(readAnswers(1) == Set(ReadAt(1))))
    .then(advanceClock)
    .then(check(readAnswers(1) == Set(ReadAt(1), ReadVersionTooOld)))

  run readReplyTest = newCluster
    .then(answerWrite(writeOf(1, [], [Put({ key: 1, value: Bytes("a") })]),
      Committed({ version: 2, sums: [] })))
    .then(check({
      val found = Found({ value: Bytes("a"), version: 2 })
      and {
        isReadReply(2, [1, 2, 1], [found, Absent, found]),
        isReadReply(2, [1, 2, 1], [found]),
        not(isReadReply(2, [1, 2, 1], [])),
        not(isReadReply(2, [1, 2, 1], [Absent])),
        not(isReadReply(2, [1], [found, found])),
      }
    }))

  run partOfAValueTest = newCluster.then(check(and {
    partBytes(10, 0, 0) == 10,
    partBytes(10, 4, 3) == 3,
    partBytes(10, 8, 5) == 2,
    partBytes(10, 10, 5) == 0,
    partBytes(10, 12, 0) == 0,
  }))

  run splitTest = newCluster.then(check(and {
    isSplit({ begin: 1, end: 9 }, 2, [{ begin: 1, end: 4 }, { begin: 4, end: 9 }]),
    isSplit({ begin: 1, end: 9 }, 2, [{ begin: 1, end: 9 }]),
    not(isSplit({ begin: 1, end: 9 }, 1, [{ begin: 1, end: 4 }, { begin: 4, end: 9 }])),
    not(isSplit({ begin: 1, end: 9 }, 2, [{ begin: 1, end: 4 }, { begin: 5, end: 9 }])),
    not(isSplit({ begin: 1, end: 9 }, 2, [{ begin: 1, end: 5 }, { begin: 4, end: 9 }])),
    not(isSplit({ begin: 1, end: 9 }, 2, [{ begin: 1, end: 4 }])),
  }))
}

// Clients that read a snapshot and then write, while others write without
// conditions.
module transactions {
  import kalanjiyam_client.* from "../api/kalanjiyam_client"

  // False: the client tests only the keys that it saw, not the whole range.
  const TESTS_WHOLE_RANGE: bool

  pure val KEYS = Set(1, 2)
  pure val RANGE = { begin: 1, end: 3 }
  pure val CLIENTS = Set("ana", "bo")
  pure val MAX_WRITES = 4

  type Task = DeleteAll | AddKeyIfNoneExists(Key)

  // The snapshot that each client reads. Version 0: none.
  var reading: str -> Version
  var committed: Set[{ since: Version, version: Version }]
  var writes: int

  action init = all {
    newCluster,
    reading' = CLIENTS.mapBy(_ => 0),
    committed' = Set(),
    writes' = 0,
  }

  action writeAlone(mutation: Mutation): bool = all {
    writes < MAX_WRITES,
    val write = { id: writes, commitBy: 0, conditions: [], mutations: [mutation] }
    nondet answer = writeAnswers(write).oneOf()
    answerWrite(write, answer),
    writes' = writes + 1,
    reading' = reading,
    committed' = committed,
  }

  action read(client: str): bool = all {
    reading.get(client) == 0,
    reading' = reading.set(client, latest),
    // The clock stands still, so nothing expires here.
    now' = now,
    history' = history,
    longReads' = longReads,
    uploads' = uploads,
    decided' = decided,
    committed' = committed,
    writes' = writes,
  }

  action finish(client: str, task: Task): bool = {
    val since = reading.get(client)
    val seen = if (since > 0) keysIn(since, RANGE, false) else []
    val tested =
      if (TESTS_WHOLE_RANGE) [RANGE] else seen.foldl([], (l, key) => l.append(only(key)))
    val write = {
      id: writes,
      commitBy: 0,
      conditions: tested.foldl([], (l, r) =>
        l.append(RangeUnchanged({ range: r, since: since }))),
      mutations: match task {
        | DeleteAll => [DeleteRange(RANGE)]
        | AddKeyIfNoneExists(key) => [Put({ key: key, value: Bytes("") })]
      },
    }
    all {
      since > 0,
      writes < MAX_WRITES,
      match task { | DeleteAll => true | AddKeyIfNoneExists(_) => seen == [] },
      nondet answer = writeAnswers(write).oneOf()
      all {
        answerWrite(write, answer),
        committed' = match answer {
          | Committed(c) => committed.union(Set({ since: since, version: c.version }))
          | _ => committed
        },
      },
      reading' = reading.set(client, 0),
      writes' = writes + 1,
    }
  }

  action step = any {
    nondet key = KEYS.oneOf()
    nondet mutation = Set(Put({ key: key, value: Bytes("") }), Delete(key)).oneOf()
    writeAlone(mutation),
    nondet client = CLIENTS.oneOf()
    read(client),
    nondet client = CLIENTS.oneOf()
    nondet task = Set(DeleteAll, AddKeyIfNoneExists(1), AddKeyIfNoneExists(2)).oneOf()
    finish(client, task),
  }

  // Of two transactions that change the same key, only the first can commit.
  val firstCommitterWins = committed.forall(t =>
    (t.since + 1).to(t.version - 1).forall(v =>
      snapshot(v).changed.intersect(snapshot(t.version).changed) == Set()))

  // What a transaction read is still true when it commits, so it behaves as if
  // it ran alone at that moment.
  val serializable = committed.forall(t =>
    KEYS.forall(k => lookup(t.since, k) == lookup(t.version - 1, k)))

  val safe = firstCommitterWins and serializable

  // Reached by at least one run, so the checks above have something to test.
  val noTwoCommits = committed.size() < 2
}
module transactions_ok {
  import transactions(TESTS_WHOLE_RANGE = true).*
}
module transactions_that_test_only_seen_keys {
  import transactions(TESTS_WHOLE_RANGE = false).*
}

// Writes whose messages are lost, late, or repeated, while time passes.
module retries {
  import kalanjiyam_client.* from "../api/kalanjiyam_client"

  // False: the client computes a new commit time when it sends a write again.
  const KEEPS_COMMIT_BY: bool

  pure val END = 5
  pure val WRITES = Set(
    // Both want the same upload.
    { id: 1, commitBy: 1, conditions: [], mutations: [PutUpload({ key: 1, token: 7 })] },
    {
      id: 2,
      commitBy: 2,
      conditions: [Exists(2)],
      mutations: [PutUpload({ key: 1, token: 7 }), Add({ key: 2, delta: 1 })],
    },
    { id: 3, commitBy: 1, conditions: [], mutations: [Add({ key: 2, delta: 1 })] },
  )

  // Every answer that was sent, with the id of its write.
  var answers: Set[(int, WriteAnswer)]

  action init = all { newCluster, answers' = Set() }

  action step = any {
    all { now < END, advanceClock, answers' = answers },
    all { upload(7, 1, Bytes("large"), 2), answers' = answers },
    // Any attempt can arrive at any time.
    nondet original = WRITES.oneOf()
    nondet commitBy =
      (if (KEEPS_COMMIT_BY) Set(original.commitBy) else Set(original.commitBy, now + 1)).oneOf()
    val write = { ...original, commitBy: commitBy }
    nondet answer = writeAnswers(write).oneOf()
    all { answerWrite(write, answer), answers' = answers.union(Set((write.id, answer))) },
  }

  // The answers that settle what happened to a write.
  def finalAnswers(id: int): Set[WriteAnswer] =
    answers.filter(a => a._1 == id and a._2 != OutcomeUnknown).map(a => a._2)
  def didCommit(id: int): bool =
    finalAnswers(id).exists(a => match a { | Committed(_) => true | _ => false })

  // So no write applies twice, and none applies after an answer that said no.
  val oneFinalAnswer = WRITES.forall(w => finalAnswers(w.id).size() <= 1)
  val uploadIsUsedOnce = not(didCommit(1) and didCommit(2))
  val noOtherCommits = latest == 1 + WRITES.filter(w => didCommit(w.id)).size()

  val safe = and { oneFinalAnswer, uploadIsUsedOnce, noOtherCommits }

  // Reached by at least one run, so the checks above have something to test.
  val noUploadCommitsAfterAnother = not(didCommit(2) and didCommit(3))
}
module retries_ok {
  import retries(KEEPS_COMMIT_BY = true).*
}
module retries_with_new_commit_by {
  import retries(KEEPS_COMMIT_BY = false).*
}

// A scan of several pages, while others change the range.
module scans {
  import kalanjiyam_client.* from "../api/kalanjiyam_client"

  // False: the client goes on with the latest version for every page.
  const KEEPS_VERSION: bool

  pure val RANGE = { begin: 1, end: 5 }
  pure val MAX_WRITES = 3

  var reverse: bool
  // Of the first page.
  var version: Version
  var remaining: Set[KeyRange]
  var seen: List[Key]

  action init = all {
    nondet stored = 1.to(4).powerset().oneOf()
    history' = [{
      entries: stored.mapBy(_ => { value: Bytes(""), version: 1 }),
      changed: stored,
      touched: Set(),
      committedAt: 0,
    }],
    now' = 0,
    longReads' = Set(),
    uploads' = Map(),
    decided' = Map(),
    nondet direction = Set(false, true).oneOf()
    reverse' = direction,
    version' = 0,
    remaining' = Set(RANGE),
    seen' = [],
  }

  action writeAlone(mutation: Mutation): bool = all {
    latest <= MAX_WRITES,
    val write = { id: latest, commitBy: 0, conditions: [], mutations: [mutation] }
    nondet answer = writeAnswers(write).oneOf()
    answerWrite(write, answer),
    reverse' = reverse,
    version' = version,
    remaining' = remaining,
    seen' = seen,
  }

  action readPage(scanned: KeyRange): bool = {
    val readVersion = if (version == 0 or not(KEEPS_VERSION)) latest else version
    nondet page = pages(readVersion, scanned, reverse).oneOf()
    all {
      remaining' = page.remaining,
      seen' = seen.concat(page.keys),
      version' = if (version == 0) readVersion else version,
      reverse' = reverse,
      now' = now,
      history' = history,
      longReads' = longReads,
      uploads' = uploads,
      decided' = decided,
    }
  }

  action step = any {
    nondet key = 1.to(4).oneOf()
    nondet mutation = Set(Put({ key: key, value: Bytes("") }), Delete(key)).oneOf()
    writeAlone(mutation),
    all { remaining != Set(), nondet scanned = remaining.oneOf() readPage(scanned) },
  }

  // No key is missed or returned twice, and all are in order.
  val safe = remaining == Set() implies seen == keysIn(version, RANGE, reverse)
}
module scans_ok {
  import scans(KEEPS_VERSION = true).*
}
module scans_at_changing_versions {
  import scans(KEEPS_VERSION = false).*
}
