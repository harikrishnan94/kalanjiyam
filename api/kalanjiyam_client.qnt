// What a Kalanjiyam cluster promises to its clients. kalanjiyam_client.proto
// defines the messages, their fields, and their size limits. This file defines
// what the answers mean.
//
// The contract is a model of the whole cluster as one machine. Each request
// takes effect in one step, at some moment between when the client sends it and
// when it gets the answer. A cluster is correct if no client can tell it apart
// from this machine.
//
// The model leaves out UNAVAILABLE and INTERNAL. A cluster can answer any
// request with them at any time. They say nothing about whether it took effect.
module kalanjiyam_client {
  // ----- Limits. One unit of time is 10 minutes. -----

  // How long a version can be read after it was the latest one.
  pure val SNAPSHOT_TIME = 1
  // The longest limit of BeginRead.
  pure val MAX_READ_TIME = 3
  // How far ahead commit_by_us can be.
  pure val MAX_COMMIT_AHEAD = 3
  // How long the answer to a write is kept after its commit_by_us.
  pure val ANSWER_TIME = 1
  // The longest time that an unused upload is kept.
  pure val MAX_KEEP_TIME = 144

  // Add works on numbers of 8 bytes. The model uses a small bound instead,
  // because the model checker has no numbers that large.
  pure val MAX_NUMBER = 100

  // ----- Data -----

  // Only the order of keys matters, so a number stands for each key.
  type Key = int
  // The model counts versions one by one. Those of a cluster can have gaps. Use
  // them only to compare them and to send them back to the same cluster.
  type Version = int
  type Time = int

  // From begin up to, but not including, end. If end is not after begin, the
  // range has no keys.
  type KeyRange = { begin: Key, end: Key }
  pure val FIRST_KEY = 0
  // An end after every key. In the messages it is an empty end.
  pure val NO_END = 1000

  pure def covers(r: KeyRange, key: Key): bool =
    r.begin <= key and key < r.end
  pure def only(key: Key): KeyRange = { begin: key, end: key + 1 }
  pure def overlap(a: KeyRange, b: KeyRange): bool =
    a.begin < a.end and b.begin < b.end and a.begin < b.end and b.begin < a.end

  // Number is any value of 8 bytes, and Bytes is any other value.
  type Value = Number(int) | Bytes(str)
  type Entry = { value: Value, version: Version }
  type Lookup = Found(Entry) | Absent

  // The state after a commit.
  type Snapshot = {
    // The version of an entry is that of the write that stored its value.
    entries: Key -> Entry,
    // What the commit stored or removed.
    changed: Set[Key],
    // What it named, also deletes that found nothing.
    touched: Set[KeyRange],
    committedAt: Time,
  }

  type Upload = { key: Key, value: Value, keepUntil: Time, used: bool }

  // ----- Requests and answers -----

  type Condition =
    | VersionIs({ key: Key, version: Version })  // version 0: the key is absent
    | Exists(Key)
    | ValueIs({ key: Key, value: Value })
    | RangeEmpty(KeyRange)
    | RangeUnchanged({ range: KeyRange, since: Version })

  type Mutation =
    | Put({ key: Key, value: Value })
    | PutUpload({ key: Key, token: int })
    | Delete(Key)
    | DeleteRange(KeyRange)
    | Add({ key: Key, delta: int })

  // The client must send the same id and commitBy each time it sends the same
  // write, and must never use the id for another write.
  type Write = {
    id: int,
    commitBy: Time,
    conditions: List[Condition],
    mutations: List[Mutation],
  }

  // Counted from 0, in the order of the request.
  type Check = OnCondition(int) | OnMutation(int)

  // The answers after ConditionFailed, and those of a read, are kinds of Error.
  // Invalid stands for INVALID_ARGUMENT.
  type WriteAnswer =
    | Committed({ version: Version, sums: List[int] })
    // Some of the checks that failed, at least one.
    | ConditionFailed(Set[Check])
    // The history that RangeUnchanged needs is gone.
    | WriteVersionTooOld
    // An upload has expired, was used by another write, or is for another key.
    | NoSuchUpload
    // The write was not applied and never will be.
    | DeadlineExceeded
    // The cluster has forgotten whether the write was applied.
    | OutcomeUnknown
    | WriteInvalid

  type ReadAnswer = ReadAt(Version) | ReadVersionTooOld | ReadInvalid

  // ----- The cluster -----

  // The clock that HelloReply reports.
  var now: Time
  // Every state so far. The first one is empty, and its version is 1.
  var history: List[Snapshot]
  // What BeginRead has promised.
  var longReads: Set[{ version: Version, until: Time }]
  // By token.
  var uploads: int -> Upload
  // The answers that the cluster remembers, by the id of the write.
  var decided: int -> { answer: WriteAnswer, keepUntil: Time }

  action newCluster = all {
    now' = 0,
    history' = [{ entries: Map(), changed: Set(), touched: Set(), committedAt: 0 }],
    longReads' = Set(),
    uploads' = Map(),
    decided' = Map(),
  }

  action advanceClock = all {
    now' = now + 1,
    decided' = decided.keys().filter(id => decided.get(id).keepUntil > now)
      .mapBy(id => decided.get(id)),
    history' = history,
    longReads' = longReads,
    uploads' = uploads,
  }

  val latest: Version = history.length()
  def snapshot(version: Version): Snapshot = history[version - 1]

  def lookup(version: Version, key: Key): Lookup = {
    val entries = snapshot(version).entries
    if (entries.keys().contains(key)) Found(entries.get(key)) else Absent
  }

  // True as long as the cluster must be able to read this version, and to test
  // what has changed since then.
  def isKept(version: Version): bool = or {
    version == latest,
    now <= snapshot(version + 1).committedAt + SNAPSHOT_TIME,
    longReads.exists(r => r.version == version and now <= r.until),
  }

  // ----- Reads -----

  // The version that a Read or Scan returns for this at_version. A read of the
  // latest version that is sent after another answer never sees an older state
  // than that answer did.
  def readAnswers(atVersion: Version): Set[ReadAnswer] =
    if (atVersion == 0) Set(ReadAt(latest))
    else if (atVersion < 0 or atVersion > latest) Set(ReadInvalid)
    else if (isKept(atVersion)) Set(ReadAt(atVersion))
    else Set(ReadAt(atVersion), ReadVersionTooOld)

  // ReadReply.values are the first results, at least one.
  def isReadReply(version: Version, wanted: List[Key], values: List[Lookup]): bool = and {
    1 <= values.length() and values.length() <= wanted.length(),
    values.indices().forall(i => values[i] == lookup(version, wanted[i])),
  }

  // How many bytes KeyRead returns of a value. The limit is its field length.
  pure def partBytes(valueBytes: int, offset: int, limit: int): int = {
    val rest = if (offset < valueBytes) valueBytes - offset else 0
    if (limit == 0 or limit > rest) rest else limit
  }

  // In the order of the scan.
  def keysIn(version: Version, scanned: KeyRange, reverse: bool): List[Key] =
    snapshot(version).entries.keys().filter(k => scanned.covers(k))
      .fold([], (sorted, key) => {
        def before(other) = if (reverse) other > key else other < key
        sorted.select(k => before(k)).append(key).concat(sorted.select(k => not(before(k))))
      })

  // The scan is complete if remaining is empty. Else it has one range. The next
  // request scans that range at the same version and in the same direction.
  type Page = { keys: List[Key], remaining: Set[KeyRange] }

  // Every page that ScanReply can have. The servers choose where to stop, but
  // remaining is always smaller than range. A page can be empty.
  def pages(version: Version, scanned: KeyRange, reverse: bool): Set[Page] = {
    val whole = { keys: keysIn(version, scanned, reverse), remaining: Set() }
    val partial = (scanned.begin + 1).to(scanned.end - 1).map(cut => {
      val low = { begin: scanned.begin, end: cut }
      val high = { begin: cut, end: scanned.end }
      if (reverse) { keys: keysIn(version, high, reverse), remaining: Set(low) }
      else { keys: keysIn(version, low, reverse), remaining: Set(high) }
    })
    partial.union(Set(whole))
  }

  // SplitRangeReply. Its read_version is the latest version.
  pure def isSplit(whole: KeyRange, maxPieces: int, pieces: List[KeyRange]): bool = and {
    1 <= pieces.length() and pieces.length() <= maxPieces,
    pieces[0].begin == whole.begin,
    pieces[pieces.length() - 1].end == whole.end,
    pieces.indices().forall(i => i > 0 implies pieces[i].begin == pieces[i - 1].end),
    pieces.length() > 1 implies pieces.indices().forall(i => pieces[i].begin < pieces[i].end),
  }

  // The reply has the latest version.
  action beginRead(limit: Time): bool = all {
    1 <= limit and limit <= MAX_READ_TIME,
    longReads' = longReads.union(Set({ version: latest, until: now + limit })),
    now' = now,
    history' = history,
    uploads' = uploads,
    decided' = decided,
  }

  // ----- Writes -----

  // An upload changes nothing that a read can see. Each one gets a new token,
  // also when a client repeats it.
  action upload(token: int, key: Key, value: Value, keep: Time): bool = all {
    1 <= keep and keep <= MAX_KEEP_TIME,
    not(uploads.keys().contains(token)),
    uploads' = uploads.put(token, { key: key, value: value, keepUntil: now + keep, used: false }),
    now' = now,
    history' = history,
    longReads' = longReads,
    decided' = decided,
  }

  def hasUpload(key: Key, token: int): bool = and {
    uploads.keys().contains(token),
    uploads.get(token).key == key,
    not(uploads.get(token).used),
    now <= uploads.get(token).keepUntil,
  }

  def commitsSince(version: Version): Set[Snapshot] =
    (version + 1).to(latest).map(v => snapshot(v))

  def holds(condition: Condition): bool = match condition {
    | VersionIs(c) => match lookup(latest, c.key) {
        | Found(entry) => entry.version == c.version
        | Absent => c.version == 0
      }
    | Exists(key) => lookup(latest, key) != Absent
    | ValueIs(c) => match lookup(latest, c.key) {
        | Found(entry) => entry.value == c.value
        | Absent => false
      }
    | RangeEmpty(r) => keysIn(latest, r, false) == []
    | RangeUnchanged(c) =>
        commitsSince(c.since).forall(s => s.changed.forall(k => not(c.range.covers(k))))
  }

  // RangeUnchanged can also fail because of a delete that found nothing.
  def canFail(condition: Condition): bool = or {
    not(holds(condition)),
    match condition {
      | RangeUnchanged(c) =>
          commitsSince(c.since).exists(s => s.touched.exists(r => overlap(r, c.range)))
      | _ => false
    },
  }

  type Effect = {
    entries: Key -> Entry,
    changed: Set[Key],
    touched: Set[KeyRange],
    // One for each Add.
    sums: List[int],
    failed: Set[Check],
  }

  // The mutations apply in order, and each one sees the effects of those before
  // it. All values get the version of the commit.
  def effectOf(mutations: List[Mutation]): Effect = {
    val start = {
      entries: snapshot(latest).entries, changed: Set(), touched: Set(), sums: [], failed: Set()
    }
    def store(effect, key, value) = {
      ...effect,
      entries: effect.entries.put(key, { value: value, version: latest + 1 }),
      changed: effect.changed.union(Set(key)),
      touched: effect.touched.union(Set(only(key))),
    }
    def remove(effect, removed) = {
      val gone = effect.entries.keys().filter(k => removed.covers(k))
      {
        ...effect,
        entries: effect.entries.keys().exclude(gone).mapBy(k => effect.entries.get(k)),
        changed: effect.changed.union(gone),
        touched: effect.touched.union(Set(removed)),
      }
    }
    range(0, mutations.length()).foldl(start, (effect, i) => match mutations[i] {
      | Put(m) => store(effect, m.key, m.value)
      | PutUpload(m) =>
          if (hasUpload(m.key, m.token)) store(effect, m.key, uploads.get(m.token).value)
          else effect
      | Delete(key) => remove(effect, only(key))
      | DeleteRange(r) => remove(effect, r)
      | Add(m) => {
          // An absent key counts as 0.
          val old =
            if (effect.entries.keys().contains(m.key)) effect.entries.get(m.key).value
            else Number(0)
          val failure = { ...effect, failed: effect.failed.union(Set(OnMutation(i))) }
          match old {
            | Bytes(_) => failure
            | Number(n) =>
                val sum = n + m.delta
                if (-MAX_NUMBER <= sum and sum <= MAX_NUMBER)
                  { ...store(effect, m.key, Number(sum)), sums: effect.sums.append(sum) }
                else failure
          }
        }
    })
  }

  def isValid(write: Write): bool = and {
    write.mutations.length() > 0,
    write.commitBy <= now + MAX_COMMIT_AHEAD,
    write.mutations.indices().forall(i =>
      write.mutations[i] != DeleteRange({ begin: FIRST_KEY, end: NO_END })),
    write.conditions.indices().forall(i => match write.conditions[i] {
      | RangeUnchanged(c) => 1 <= c.since and c.since <= latest
      | _ => true
    }),
  }

  // What the cluster can decide about a write that it does not know yet.
  def decisions(write: Write): Set[WriteAnswer] = {
    val effect = effectOf(write.mutations)
    val conditions = write.conditions.indices()
    val hasUploads = write.mutations.indices().forall(i => match write.mutations[i] {
      | PutUpload(m) => hasUpload(m.key, m.token)
      | _ => true
    })
    val isHistoryKept = conditions.forall(i => match write.conditions[i] {
      | RangeUnchanged(c) => isKept(c.since)
      | _ => true
    })
    val failures = effect.failed.union(
      conditions.filter(i => canFail(write.conditions[i])).map(i => OnCondition(i)))
    val canCommit = and {
      hasUploads,
      effect.failed == Set(),
      conditions.forall(i => holds(write.conditions[i])),
    }
    if (now > write.commitBy) Set(DeadlineExceeded)
    else Set(
      if (canCommit) Set(Committed({ version: latest + 1, sums: effect.sums })) else Set(),
      failures.powerset().exclude(Set(Set())).map(f => ConditionFailed(f)),
      if (hasUploads) Set() else Set(NoSuchUpload),
      if (isHistoryKept) Set() else Set(WriteVersionTooOld)
    ).flatten()
  }

  // Every answer that a write can get now. The first decision is the answer for
  // every later attempt, until the cluster forgets it.
  def writeAnswers(write: Write): Set[WriteAnswer] =
    if (decided.keys().contains(write.id)) Set(decided.get(write.id).answer)
    else if (now > write.commitBy + ANSWER_TIME) Set(OutcomeUnknown)
    else if (not(isValid(write))) Set(WriteInvalid)
    else decisions(write)

  // The cluster handles one attempt of a write and gives this answer. The answer
  // can get lost, and an attempt can arrive late or more than once.
  action answerWrite(write: Write, answer: WriteAnswer): bool = all {
    writeAnswers(write).contains(answer),
    val isNew = and {
      not(decided.keys().contains(write.id)),
      answer != OutcomeUnknown,
      answer != WriteInvalid,
    }
    val commits = isNew and match answer { | Committed(_) => true | _ => false }
    val effect = effectOf(write.mutations)
    val used = write.mutations.indices().map(i => match write.mutations[i] {
      | PutUpload(m) => Set(m.token)
      | _ => Set()
    }).flatten()
    all {
      decided' =
        if (isNew)
          decided.put(write.id, { answer: answer, keepUntil: write.commitBy + ANSWER_TIME })
        else decided,
      history' =
        if (commits)
          history.append({
            entries: effect.entries,
            changed: effect.changed,
            touched: effect.touched,
            committedAt: now,
          })
        else history,
      uploads' =
        if (commits)
          uploads.keys().mapBy(t =>
            { ...uploads.get(t), used: uploads.get(t).used or used.contains(t) })
        else uploads,
      now' = now,
      longReads' = longReads,
    },
  }
}
