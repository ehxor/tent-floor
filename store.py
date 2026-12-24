"""
store.py — shared, durable state for the pollers.

Before this module, every poller kept its change-detection state in process
memory and lost it on restart, and each one solved the problem differently:
PulsePoint diffed nested dicts, BC Wildfire snapshotted a fixed field list,
Nanaimo Fire kept a set of seen ids. Two of them papered over the restart
problem by silently swallowing their first poll; the third re-announced every
active incident every time the process came up.

The duplication was in the diffing *algorithm*, not the storage, so that is
what is shared here. Each source keeps its own table with real columns; the
Reconciler is the one copy of "here is everything I can see right now, tell me
what changed".

Usage:
    store = Store("tentfloor.db")
    recon = store.reconciler("wildfires", key=("guid",),
                             tracked=("stage_code", "size_ha"))
    for change in recon.sync(rows):
        ...

Requirements:
    None (stdlib only)
"""

import json
import sqlite3
import threading
import time

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
DEFAULT_DB_PATH = "tentfloor.db"
DEFAULT_RETENTION_DAYS = 30

# Columns every reconciled table carries. The Reconciler owns these three;
# every other column belongs to the source.
LIFECYCLE_COLUMNS = ("first_seen", "last_seen", "gone_at")


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------
def _migration_001(cur):
    """Initial schema: one table per source, plus the kv store.

    Key columns are declared with no type affinity on purpose. The Reconciler
    matches keys by exact value, so a key must come back out of the database
    as the type it went in as. A TEXT column would coerce an integer id to
    "123", the next poll would look up 123, miss, and re-announce the same
    incident forever. BLOB affinity stores each value as given.

    Every table also carries a `scope`, which is part of its primary key. Two
    pollers can watch the same upstream source with different filters — the
    shipped config runs PulsePoint agency EMS1201 twice, once per unit prefix,
    and BC Wildfire twice with different fire centres. Without a scope they
    would share rows, each would read the other's incidents as missing from
    its own snapshot, and the pair would flap between cleared and re-declared
    forever.
    """
    cur.execute("""
        CREATE TABLE pulsepoint_incidents (
            scope           TEXT NOT NULL,
            incident_id,
            agency          TEXT,
            call_type_code  TEXT,
            call_type       TEXT,
            address         TEXT,
            call_time       TEXT,
            raw             TEXT,
            first_seen      REAL,
            last_seen       REAL,
            gone_at         REAL,
            PRIMARY KEY (scope, incident_id)
        )
    """)
    cur.execute("""
        CREATE TABLE pulsepoint_units (
            scope           TEXT NOT NULL,
            incident_id,
            unit_id,
            status_code     TEXT,
            status_label    TEXT,
            first_seen      REAL,
            last_seen       REAL,
            gone_at         REAL,
            PRIMARY KEY (scope, incident_id, unit_id)
        )
    """)
    cur.execute("""
        CREATE TABLE nanaimo_incidents (
            scope           TEXT NOT NULL,
            incident_id,
            call_type       TEXT,
            location        TEXT,
            apparatuses     TEXT,
            timestamp       TEXT,
            time            TEXT,
            date            TEXT,
            raw             TEXT,
            first_seen      REAL,
            last_seen       REAL,
            gone_at         REAL,
            PRIMARY KEY (scope, incident_id)
        )
    """)
    cur.execute("""
        CREATE TABLE wildfires (
            scope           TEXT NOT NULL,
            guid,
            label           TEXT,
            name            TEXT,
            fire_year       INTEGER,
            stage_code      TEXT,
            -- No type affinity on purpose. A REAL column would coerce an
            -- integer hectare figure to 5.0, and NUMERIC would coerce 5.0
            -- back to 5; either way the value the API sent stops round-
            -- tripping and the formatted output drifts ("5 ha" vs "5.0 ha").
            -- BLOB affinity stores ints as ints and floats as floats.
            size_ha,
            fire_of_note    INTEGER,
            fire_centre     TEXT,
            lat             REAL,
            lon             REAL,
            raw             TEXT,
            first_seen      REAL,
            last_seen       REAL,
            gone_at         REAL,
            PRIMARY KEY (scope, guid)
        )
    """)
    cur.execute("""
        CREATE TABLE kv (
            ns          TEXT,
            key         TEXT,
            value       TEXT,
            updated_at  REAL,
            PRIMARY KEY (ns, key)
        )
    """)
    # Retention sweeps scan by gone_at across every reconciled table.
    for table in ("pulsepoint_incidents", "pulsepoint_units",
                  "nanaimo_incidents", "wildfires"):
        cur.execute(f"CREATE INDEX {table}_gone_at ON {table}(gone_at)")


def _migration_002(cur):
    """The append-only event log, and each output's cursor into it.

    This is the seam between capture and presentation. Everything the system
    observes lands here first; Discord, the web feed and any future transport
    are readers that track their own position. An output that is down falls
    behind instead of losing data, which is the failure the old inline sends
    could not express — they swallowed the exception and moved on.

    `seq` is the cursor: a plain AUTOINCREMENT integer, monotonic within this
    host and never reused. The envelope's ULID `id` is the identity that
    survives leaving the host, and it is UNIQUE so replaying a batch is a
    no-op rather than a duplicate.
    """
    cur.execute("""
        CREATE TABLE events (
            seq         INTEGER PRIMARY KEY AUTOINCREMENT,
            id          TEXT NOT NULL UNIQUE,
            ts          TEXT NOT NULL,
            created_at  REAL NOT NULL,
            type        TEXT NOT NULL,
            source      TEXT,
            group_name  TEXT,
            stream      TEXT,
            tier        TEXT NOT NULL,
            body        TEXT NOT NULL
        )
    """)
    cur.execute("CREATE INDEX events_created_at ON events(created_at)")
    cur.execute("CREATE INDEX events_type ON events(type)")
    cur.execute("""
        CREATE TABLE output_cursors (
            output      TEXT PRIMARY KEY,
            seq         INTEGER NOT NULL,
            updated_at  REAL
        )
    """)


def _migration_003(cur):
    """Index the per-group read the output workers do.

    Each worker reads `WHERE seq > ? AND group_name = ?`. With only the seq
    primary key to go on, sqlite walks forward from the cursor and filters,
    so a worker for a quiet group scans the whole tail of the log on every
    pass and finds nothing. LIMIT bounds rows returned, not rows scanned, and
    the scan holds the same lock the transcription thread needs to append.
    """
    cur.execute("CREATE INDEX events_group_seq ON events(group_name, seq)")


def _migration_004(cur):
    """Audio clips, on their own retention clock.

    Clips are the largest and most sensitive thing stored, so they expire well
    before the events that reference them. An expired clip leaves the transcript
    intact with a dead reference, which is the intended shape: the text is the
    record, the audio is the short-lived evidence behind it.

    `id` is the sha256 of the PCM, so identical audio is stored once and a retry
    cannot produce a second copy.
    """
    cur.execute("""
        CREATE TABLE clips (
            id          TEXT PRIMARY KEY,
            path        TEXT NOT NULL,
            group_name  TEXT,
            stream      TEXT,
            duration_s  REAL,
            bytes       INTEGER,
            codec       TEXT,
            created_at  REAL NOT NULL,
            expires_at  REAL NOT NULL
        )
    """)
    cur.execute("CREATE INDEX clips_expires_at ON clips(expires_at)")


# Ordered. Append only — never edit a migration that has shipped.
MIGRATIONS = [_migration_001, _migration_002, _migration_003, _migration_004]

# Tables the retention sweep applies to.
RECONCILED_TABLES = ("pulsepoint_incidents", "pulsepoint_units",
                     "nanaimo_incidents", "wildfires")


# ---------------------------------------------------------------------------
# Value adaptation
# ---------------------------------------------------------------------------
def _adapt(value):
    """Coerce a Python value into something sqlite stores predictably.

    Booleans matter here: BC Wildfire's fireOfNoteInd arrives as a JSON bool
    but comes back out of an INTEGER column as 0/1. Normalising on the way in
    means the tracked-field comparison is comparing like with like.
    """
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True)
    return value


# ---------------------------------------------------------------------------
# Change records
# ---------------------------------------------------------------------------
class Change:
    """One difference between the last sync and this one.

    kind is one of:
        appeared     — key not previously in the table
        reappeared   — key was present, had been marked gone, and is back
        changed      — a tracked column differs
        disappeared  — key was live and is absent from this snapshot

    key is the natural key only — the reconciler's scope is a constant of the
    reconciler, so callers index the columns they actually passed in.

    'reappeared' is kept distinct from 'appeared' on purpose: the pollers
    disagree about what it means. A wildfire dropping out of the feed and
    returning is a genuine new declaration, while a Nanaimo incident that
    ages out and comes back is the same incident and must not re-announce.
    """

    __slots__ = ("kind", "key", "before", "after", "changed_fields")

    def __init__(self, kind, key, before, after, changed_fields):
        self.kind = kind
        self.key = key
        self.before = before
        self.after = after
        self.changed_fields = changed_fields

    def __repr__(self):
        return (f"Change(kind={self.kind!r}, key={self.key!r}, "
                f"changed_fields={self.changed_fields!r})")

    def __eq__(self, other):
        if not isinstance(other, Change):
            return NotImplemented
        return (self.kind == other.kind and self.key == other.key
                and self.changed_fields == other.changed_fields)


# ---------------------------------------------------------------------------
# Reconciler
# ---------------------------------------------------------------------------
class Reconciler:
    """Diffs a full snapshot against a table and records the result.

    The caller hands over every row it can currently see for this source;
    sync() reports what changed and leaves the table matching the snapshot.
    """

    def __init__(self, store, table, key, tracked=(), scope=""):
        """
        Args:
            store: the owning Store.
            table: table name. Must already exist (see MIGRATIONS).
            key: tuple of column names forming the key, excluding scope.
            tracked: tuple of columns compared to decide whether a row
                'changed'. Empty means presence-only tracking — rows are
                still updated, but never reported as changed.
            scope: isolates this reconciler's rows from other watchers of the
                same table. Every read and write is confined to it, and the
                caller never has to mention it in a row dict. Use one scope
                per (source, filter) pair — see MIGRATIONS for why.
        """
        self.store = store
        self.table = table
        self.scope = scope
        self.natural_key = tuple(key)
        self.key = ("scope",) + self.natural_key
        self.tracked = tuple(tracked)
        self.columns = store.table_columns(table)

        missing = [c for c in self.key + self.tracked if c not in self.columns]
        if missing:
            raise ValueError(f"{table}: unknown column(s) {missing}")

    # -- internals ----------------------------------------------------------
    def _key_of(self, row):
        return (self.scope,) + tuple(_adapt(row.get(c)) for c in self.natural_key)

    def _row_columns(self, row):
        """The source-owned columns present in this row, adapted."""
        data = {c: _adapt(row[c]) for c in self.columns
                if c in row and c not in LIFECYCLE_COLUMNS}
        data["scope"] = self.scope
        return data

    def _scoped(self, within):
        """Combine the reconciler's scope with a caller-supplied predicate."""
        if within is None:
            return "scope = ?", [self.scope]
        where_sql, params = within
        return f"scope = ? AND ({where_sql})", [self.scope] + list(params)

    def _insert(self, cur, row, now):
        data = self._row_columns(row)
        data.update(first_seen=now, last_seen=now, gone_at=None)
        cols = ", ".join(data)
        marks = ", ".join("?" * len(data))
        cur.execute(f"INSERT INTO {self.table} ({cols}) VALUES ({marks})",
                    list(data.values()))

    def _update(self, cur, key, row, now, revive=False):
        data = self._row_columns(row)
        data["last_seen"] = now
        if revive:
            data["gone_at"] = None
        assignments = ", ".join(f"{c} = ?" for c in data)
        where = " AND ".join(f"{c} = ?" for c in self.key)
        cur.execute(f"UPDATE {self.table} SET {assignments} WHERE {where}",
                    list(data.values()) + list(key))

    def _mark_gone(self, cur, key, now):
        where = " AND ".join(f"{c} = ?" for c in self.key)
        cur.execute(f"UPDATE {self.table} SET gone_at = ? WHERE {where}",
                    [now] + list(key))

    # -- public -------------------------------------------------------------
    def sync(self, rows, within=None, now=None, detect_disappeared=True):
        """Reconcile a full snapshot against the table.

        Args:
            rows: iterable of dicts. Keys are column names; unknown keys are
                ignored, so a poller can pass a slightly wider dict.
            within: optional (where_sql, params) narrowing which existing
                rows take part, on top of this reconciler's own scope. Use it
                when a snapshot only covers a slice of the table — PulsePoint
                units are per-incident, so a poll that sees three incidents
                must not mark every other incident's units as gone.
            now: timestamp override, for tests and replay.
            detect_disappeared: when False, rows absent from the snapshot are
                left alone. PulsePoint needs this: a unit vanishing from an
                incident emits nothing today, and clearing is driven by the
                incident, not the unit.

        Returns:
            list of Change, in a stable order: appeared/reappeared/changed in
            snapshot order, then disappeared sorted by key.
        """
        now = time.time() if now is None else now
        incoming = {}
        for row in rows:
            incoming[self._key_of(row)] = row

        where_sql, where_params = self._scoped(within)

        changes = []
        with self.store.lock:
            cur = self.store.conn.cursor()
            cur.execute(f"SELECT * FROM {self.table} WHERE {where_sql}",
                        list(where_params))
            existing = {}
            for raw_row in cur.fetchall():
                d = dict(raw_row)
                existing[tuple(d[c] for c in self.key)] = d

            for key, row in incoming.items():
                old = existing.get(key)
                if old is None:
                    changes.append(Change("appeared", key[1:], None, row, {}))
                    self._insert(cur, row, now)
                elif old.get("gone_at") is not None:
                    changes.append(Change("reappeared", key[1:], old, row, {}))
                    self._update(cur, key, row, now, revive=True)
                else:
                    diff = {}
                    for field in self.tracked:
                        before = old.get(field)
                        after = _adapt(row.get(field))
                        if before != after:
                            diff[field] = {"old": before, "new": after}
                    if diff:
                        changes.append(Change("changed", key[1:], old, row, diff))
                    self._update(cur, key, row, now)

            if detect_disappeared:
                for key in sorted(existing.keys(), key=lambda k: tuple(map(str, k))):
                    old = existing[key]
                    if key in incoming or old.get("gone_at") is not None:
                        continue
                    changes.append(Change("disappeared", key[1:], old, None, {}))
                    self._mark_gone(cur, key, now)

            self.store.conn.commit()

        return changes

    def mark_gone_where(self, where_sql, params, now=None):
        """Mark live rows matching a predicate as gone. Returns the count.

        Used where disappearance is driven by something other than this
        table's own snapshot — PulsePoint units go when their incident does.
        """
        now = time.time() if now is None else now
        scoped_sql, scoped_params = self._scoped((where_sql, params))
        with self.store.lock:
            cur = self.store.conn.cursor()
            cur.execute(
                f"UPDATE {self.table} SET gone_at = ? "
                f"WHERE gone_at IS NULL AND ({scoped_sql})",
                [now] + scoped_params)
            self.store.conn.commit()
            return cur.rowcount

    def live_keys(self, within=None):
        """Natural keys currently live in this scope, for seeding/inspection."""
        where_sql, where_params = self._scoped(within)
        cols = ", ".join(self.natural_key)
        with self.store.lock:
            cur = self.store.conn.cursor()
            cur.execute(
                f"SELECT {cols} FROM {self.table} "
                f"WHERE gone_at IS NULL AND ({where_sql})", where_params)
            return [tuple(r) for r in cur.fetchall()]


# ---------------------------------------------------------------------------
# Key/value store
# ---------------------------------------------------------------------------
class KV:
    """Small durable facts, namespaced. Values are JSON-encoded."""

    def __init__(self, store):
        self.store = store

    def get(self, ns, key, default=None):
        with self.store.lock:
            cur = self.store.conn.cursor()
            cur.execute("SELECT value FROM kv WHERE ns = ? AND key = ?", (ns, key))
            row = cur.fetchone()
        if row is None:
            return default
        try:
            return json.loads(row[0])
        except (TypeError, ValueError):
            return default

    def set(self, ns, key, value, now=None):
        now = time.time() if now is None else now
        payload = json.dumps(value)
        with self.store.lock:
            self.store.conn.execute(
                "INSERT INTO kv (ns, key, value, updated_at) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(ns, key) DO UPDATE SET value = excluded.value, "
                "updated_at = excluded.updated_at",
                (ns, key, payload, now))
            self.store.conn.commit()

    def delete(self, ns, key):
        with self.store.lock:
            self.store.conn.execute("DELETE FROM kv WHERE ns = ? AND key = ?",
                                    (ns, key))
            self.store.conn.commit()

    def all(self, ns):
        """Every key in a namespace, as a dict."""
        with self.store.lock:
            cur = self.store.conn.cursor()
            cur.execute("SELECT key, value FROM kv WHERE ns = ?", (ns,))
            rows = cur.fetchall()
        out = {}
        for key, value in rows:
            try:
                out[key] = json.loads(value)
            except (TypeError, ValueError):
                continue
        return out


# ---------------------------------------------------------------------------
# Event log
# ---------------------------------------------------------------------------
class EventLog:
    """Append-only log of everything the system has observed.

    Producers append and never block on a consumer; consumers read forward from
    a cursor they own. See docs/architecture.md.
    """

    def __init__(self, store):
        self.store = store

    def append(self, event, now=None):
        """Append an envelope. Returns its seq.

        Idempotent on the envelope's ULID: appending the same event twice
        returns the original seq without writing again, so a retried batch or a
        replayed fixture cannot duplicate.
        """
        now = time.time() if now is None else now
        body = json.dumps(event, separators=(",", ":"), sort_keys=True)
        with self.store.lock:
            cur = self.store.conn.cursor()
            cur.execute(
                "INSERT OR IGNORE INTO events "
                "(id, ts, created_at, type, source, group_name, stream, tier, body) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (event["id"], event["ts"], now, event["type"], event.get("source"),
                 event.get("group"), event.get("stream"), event["tier"], body))
            if cur.rowcount == 0:
                seq = cur.execute("SELECT seq FROM events WHERE id = ?",
                                  (event["id"],)).fetchone()[0]
            else:
                seq = cur.lastrowid
            self.store.conn.commit()
        return seq

    def read_after(self, seq, limit=100, tiers=None, group=None):
        """Events with seq strictly greater than `seq`, oldest first.

        Returns (seq, envelope) pairs. `tiers` restricts to a set of tiers —
        the edge uses it to serve a public reader without loading sensitive
        bodies it is only going to discard. `group` restricts to one group's
        events, which is how each output worker sees only its own destination's
        traffic while sharing a single log.
        """
        sql = "SELECT seq, body FROM events WHERE seq > ?"
        params = [seq]
        if tiers:
            tiers = list(tiers)
            sql += f" AND tier IN ({', '.join('?' * len(tiers))})"
            params.extend(tiers)
        if group is not None:
            sql += " AND group_name = ?"
            params.append(group)
        sql += " ORDER BY seq LIMIT ?"
        params.append(limit)
        with self.store.lock:
            rows = self.store.conn.execute(sql, params).fetchall()
        return [(row["seq"], json.loads(row["body"])) for row in rows]

    def recent(self, types=None, limit=20, group=None):
        """Most recent events, newest first.

        A diagnostic read, not a delivery path: it ignores cursors and does
        not advance anything. `store.py --health` uses it to answer "is this
        poller working", which before this had no answer that outlived the
        terminal the poller was printing to.
        """
        sql = "SELECT seq, body FROM events"
        where = []
        params = []
        if types:
            types = list(types)
            where.append(f"type IN ({', '.join('?' * len(types))})")
            params.extend(types)
        if group is not None:
            where.append("group_name = ?")
            params.append(group)
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY seq DESC LIMIT ?"
        params.append(limit)
        with self.store.lock:
            rows = self.store.conn.execute(sql, params).fetchall()
        return [(row["seq"], json.loads(row["body"])) for row in rows]

    def window(self, start, end, group, stream, types):
        """One stream's events of `types` appended in [start, end) epoch
        seconds, oldest first — plus its group's stream-less events, which is
        where the pollers' CAD and wildfire events live.

        Bounded by append time rather than `ts`, because append time is
        indexed and the two differ by transcription latency at most.
        """
        types = list(types)
        sql = (f"SELECT seq, body FROM events "
               f"WHERE created_at >= ? AND created_at < ? AND group_name = ? "
               f"AND (stream = ? OR stream IS NULL) "
               f"AND type IN ({', '.join('?' * len(types))}) ORDER BY seq")
        with self.store.lock:
            rows = self.store.conn.execute(
                sql, [start, end, group, stream] + types).fetchall()
        return [(row["seq"], json.loads(row["body"])) for row in rows]

    def latest_seq(self, group=None):
        """The head of the log, optionally for one group.

        A consumer that only reads one group must compare against that group's
        head. Measuring it against the global head reports a worker as behind
        whenever any *other* group has appended since, which never clears.
        """
        sql = "SELECT MAX(seq) FROM events"
        params = []
        if group is not None:
            sql += " WHERE group_name = ?"
            params.append(group)
        with self.store.lock:
            row = self.store.conn.execute(sql, params).fetchone()
        return row[0] or 0

    def count(self):
        with self.store.lock:
            return self.store.conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]

    # -- cursors ------------------------------------------------------------
    def cursor(self, output):
        """Where `output` has read up to. 0 means it has consumed nothing."""
        with self.store.lock:
            row = self.store.conn.execute(
                "SELECT seq FROM output_cursors WHERE output = ?", (output,)).fetchone()
        return row[0] if row else 0

    def ensure_cursor(self, output, default_seq, now=None):
        """Return `output`'s cursor, creating it at `default_seq` if absent.

        A cursor that has never existed is not the same as a cursor at 0, and
        cursor() cannot tell them apart. It matters because the log predates
        any given output name — events have been appended since the log was
        introduced, regardless of which destinations existed then. A brand new
        destination starting at 0 would re-deliver everything still inside the
        retention window, which for a Discord webhook means a month of backlog
        in one burst.

        So a new cursor starts at the head: it carries forward from now, and
        backfilling is a deliberate act (pass a lower default_seq) rather than
        the default.
        """
        now = time.time() if now is None else now
        with self.store.lock:
            cur = self.store.conn.cursor()
            cur.execute(
                "INSERT OR IGNORE INTO output_cursors (output, seq, updated_at) "
                "VALUES (?, ?, ?)", (output, default_seq, now))
            self.store.conn.commit()
            row = cur.execute("SELECT seq FROM output_cursors WHERE output = ?",
                              (output,)).fetchone()
        return row[0]

    def advance(self, output, seq, now=None):
        """Record that `output` has durably handled everything up to `seq`.

        Never moves a cursor backwards. A consumer that crashes mid-batch
        re-reads from its last committed position, so delivery is at-least-once
        and the far side is expected to tolerate a repeat — which is what the
        envelope's stable ULID is for.
        """
        now = time.time() if now is None else now
        with self.store.lock:
            self.store.conn.execute(
                "INSERT INTO output_cursors (output, seq, updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(output) DO UPDATE SET "
                "seq = MAX(seq, excluded.seq), updated_at = excluded.updated_at",
                (output, seq, now))
            self.store.conn.commit()

    def cursors(self):
        with self.store.lock:
            rows = self.store.conn.execute(
                "SELECT output, seq FROM output_cursors").fetchall()
        return {row["output"]: row["seq"] for row in rows}

    # -- maintenance --------------------------------------------------------
    def sweep(self, cutoff):
        """Drop events older than `cutoff` (epoch seconds). Returns
        (removed, unconsumed) where `unconsumed` counts events dropped that a
        registered output had not reached yet.

        Retention is a hard bound, so a stuck output does not get to grow the
        database without limit — but silently discarding its backlog is how you
        find out about it six weeks later. The caller reports the count.
        """
        with self.store.lock:
            cur = self.store.conn.cursor()
            cursors = [r[0] for r in
                       cur.execute("SELECT seq FROM output_cursors").fetchall()]
            unconsumed = 0
            if cursors:
                unconsumed = cur.execute(
                    "SELECT COUNT(*) FROM events WHERE created_at < ? AND seq > ?",
                    (cutoff, min(cursors))).fetchone()[0]
            cur.execute("DELETE FROM events WHERE created_at < ?", (cutoff,))
            removed = cur.rowcount
            self.store.conn.commit()
        return removed, unconsumed


# ---------------------------------------------------------------------------
# Store
# ---------------------------------------------------------------------------
class Store:
    """Owns the sqlite connection, the schema version, and the shared lock.

    One connection shared across the poller threads, serialised by an RLock.
    Volume is a handful of writes per minute, so a dedicated writer thread
    would be premature.
    """

    def __init__(self, path=DEFAULT_DB_PATH, retention_days=DEFAULT_RETENTION_DAYS):
        self.path = path
        self.retention_days = retention_days
        self.lock = threading.RLock()
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self._migrate()
        self.kv = KV(self)
        self.events = EventLog(self)
        self._columns = {}

    # -- schema -------------------------------------------------------------
    def _migrate(self):
        with self.lock:
            cur = self.conn.cursor()
            version = cur.execute("PRAGMA user_version").fetchone()[0]
            for index in range(version, len(MIGRATIONS)):
                MIGRATIONS[index](cur)
                cur.execute(f"PRAGMA user_version = {index + 1}")
            self.conn.commit()

    def table_columns(self, table):
        """Column names for a table, cached."""
        if table not in self._columns:
            with self.lock:
                cur = self.conn.cursor()
                cur.execute(f"PRAGMA table_info({table})")
                cols = [r[1] for r in cur.fetchall()]
            if not cols:
                raise ValueError(f"no such table: {table}")
            self._columns[table] = tuple(cols)
        return self._columns[table]

    # -- factories ----------------------------------------------------------
    def reconciler(self, table, key, tracked=(), scope=""):
        """Build a reconciler.

        Two watchers sharing a scope is the one misconfiguration that fails
        quietly and forever — each reads the other's rows as missing from its
        own snapshot, so the pair flaps between cleared and re-declared on every
        poll. The store cannot detect it, because what makes two watchers
        different is their upstream filter and the store never sees that. The
        check lives with the caller that knows: see check_scopes() in
        scanner_transcribe_gpu.py.
        """
        return Reconciler(self, table, key, tracked, scope)

    # -- maintenance --------------------------------------------------------
    def sweep(self, now=None):
        """Drop rows and events older than the retention window.

        This is what bounds growth — without it the tables accumulate every
        incident ever seen, which is the durable version of the unbounded
        seen_ids set this module replaces.

        Returns (rows_removed, events_removed, events_unconsumed). A non-zero
        third value means an output is more than the retention window behind
        and its backlog was dropped; the caller is expected to say so loudly.
        """
        now = time.time() if now is None else now
        cutoff = now - (self.retention_days * 86400)
        removed = 0
        with self.lock:
            cur = self.conn.cursor()
            for table in RECONCILED_TABLES:
                cur.execute(
                    f"DELETE FROM {table} WHERE gone_at IS NOT NULL AND gone_at < ?",
                    (cutoff,))
                removed += cur.rowcount
            self.conn.commit()
        events_removed, unconsumed = self.events.sweep(cutoff)
        return removed, events_removed, unconsumed

    def close(self):
        with self.lock:
            self.conn.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


# ---------------------------------------------------------------------------
# Standalone mode
# ---------------------------------------------------------------------------
# Kept as strings rather than importing events.py: this module is the bottom
# of the stack and nothing else here needs that dependency.
HEALTH_TYPES = ("poller.error", "poller.recovered",
                "stream.error", "stream.recovered",
                "process.started", "process.exited")
_FAILING_TYPES = ("poller.error", "stream.error")
_HEALTH_STATES = {"process.started": "running", "process.exited": "STOPPED"}


def _health_subject(event):
    """(label, sort key) naming what a health event is about."""
    data = event.get("data", {})
    if event["type"].startswith("process."):
        return "scanner process", ("process", "", "")
    if event["type"].startswith("stream."):
        stream, component = event.get("stream"), data.get("component")
        return f"{stream} {component}", ("stream", stream or "", component or "")
    poller, target = data.get("poller"), data.get("target")
    label = f"{poller} {target}" if target else str(poller)
    return label, ("poller", poller or "", target or "")


def print_health(store, limit=20, history=False):
    """Each poller's and stream's most recent health event.

    The log holds the history; this answers the only question worth asking
    first, which is whether the thing is working right now. A subject with no
    row at all has either never failed or never started, and those are not
    the same — the row count is printed so an empty log reads as "nothing has
    been recorded" rather than "everything is fine".

    `history` prints every scanned event newest first instead, which is what
    you want when working out *why* a feed went quiet rather than whether it is.
    """
    rows = store.events.recent(types=HEALTH_TYPES, limit=limit)
    print(f"[store] {store.path}: {len(rows)} health event(s) "
          f"in the last {limit} scanned")
    print("-" * 52)
    if not rows:
        print("  none recorded")
        return

    if history:
        for _, event in rows:
            label, _key = _health_subject(event)
            if event.get("group"):
                label += f" [{event['group']}]"
            print(f"  {event['ts']}  {label}")
            print(f"      {event['render']['plain']}")
            _print_evidence(event)
        return

    latest = {}
    for _, event in rows:          # newest first, so the first wins
        label, key = _health_subject(event)
        latest.setdefault(key + (event.get("group") or "",), (label, event))

    for _key, (label, event) in sorted(latest.items()):
        if event.get("group"):
            label += f" [{event['group']}]"
        state = _HEALTH_STATES.get(
            event["type"], "FAILING" if event["type"] in _FAILING_TYPES else "ok")
        print(f"  {label:36} {state}")
        print(f"      {event['ts']}  {event['render']['plain']}")
        _print_evidence(event)


def _print_evidence(event):
    """ffmpeg's last stderr lines, or the traceback a fatal exit left."""
    data = event.get("data", {})
    for line in data.get("stderr") or ():
        print(f"        | {line}")
    for line in data.get("traceback") or ():
        for part in line.rstrip("\n").splitlines():
            print(f"        | {part}")


def main():
    import argparse

    parser = argparse.ArgumentParser(description="Inspect the Tent Floor state store")
    parser.add_argument("--db", default=DEFAULT_DB_PATH, help="Path to the sqlite file")
    parser.add_argument("--sweep", action="store_true",
                        help="Run the retention sweep and exit")
    parser.add_argument("--retention-days", type=int, default=DEFAULT_RETENTION_DAYS)
    parser.add_argument("--health", action="store_true",
                        help="Show each poller's and stream's latest health "
                             "event and exit")
    parser.add_argument("--history", action="store_true",
                        help="With --health, list every health event newest "
                             "first instead of only the latest per subject")
    parser.add_argument("--health-limit", type=int, default=20,
                        help="How many health events to scan back through")
    args = parser.parse_args()

    store = Store(args.db, retention_days=args.retention_days)

    if args.health:
        print_health(store, limit=args.health_limit, history=args.history)
        return

    if args.sweep:
        removed, events_removed, unconsumed = store.sweep()
        print(f"[store] Swept {removed} row(s) and {events_removed} event(s) "
              f"older than {args.retention_days}d")
        if unconsumed:
            print(f"[store] WARNING: {unconsumed} dropped event(s) had not been "
                  f"consumed by every output: {store.events.cursors()}")
        return

    with store.lock:
        cur = store.conn.cursor()
        version = cur.execute("PRAGMA user_version").fetchone()[0]
        print(f"[store] {args.db} (schema v{version})")
        print("-" * 52)
        for table in RECONCILED_TABLES:
            row = cur.execute(
                f"SELECT COUNT(*), SUM(gone_at IS NULL) FROM {table}").fetchone()
            total, live = row[0], row[1] or 0
            print(f"  {table:24} {live:5} live / {total:5} total")
        count = cur.execute("SELECT COUNT(*) FROM kv").fetchone()[0]
        print(f"  {'kv':24} {count:5} key(s)")


if __name__ == "__main__":
    main()
