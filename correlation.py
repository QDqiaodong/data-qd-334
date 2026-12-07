"""Finalize nearest-time event pairs only after the right-side watermark."""
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from fractions import Fraction
from typing import Optional


MAX = 2**63 - 1


@dataclass(frozen=True)
class Pair:
    event: str
    match: Optional[str]


class Correlator:
    def __init__(self, path, radius):
        if type(radius) is not int or not 0 <= radius <= MAX:
            raise ValueError('expected nonnegative radius')
        self.path, self.radius = path, radius
        with self._db(True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS policy (id INTEGER PRIMARY KEY CHECK(id=1), radius INTEGER, '
                       'watermark INTEGER)')
            db.execute('INSERT OR IGNORE INTO policy VALUES(1,?,-1)', (radius,))
            if db.execute('SELECT radius FROM policy').fetchone() != (radius,):
                raise ValueError('radius differs from stored policy')
            db.execute('CREATE TABLE IF NOT EXISTS left_events (id TEXT PRIMARY KEY, tick INTEGER)')
            db.execute('CREATE TABLE IF NOT EXISTS right_events (id TEXT PRIMARY KEY, tick INTEGER)')
            db.execute('CREATE INDEX IF NOT EXISTS right_time ON right_events (tick,id)')
            db.execute('CREATE TABLE IF NOT EXISTS pairs (id TEXT PRIMARY KEY, match TEXT)')

    @contextmanager
    def _db(self, write=False):
        with closing(sqlite3.connect(self.path, timeout=3)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    @staticmethod
    def _tick(tick):
        if type(tick) is not int or not 0 <= tick <= MAX:
            raise ValueError('expected a nonnegative int64 tick')

    @classmethod
    def _event(cls, event, tick):
        cls._tick(tick)
        if not isinstance(event, str) or not event:
            raise ValueError('expected nonempty event ID')

    @staticmethod
    def _watermark(db):
        return db.execute('SELECT watermark FROM policy').fetchone()[0]

    def add_left(self, event, tick):
        self._event(event, tick)
        if tick > MAX - self.radius:
            raise ValueError('event match window exceeds tick range')
        with self._db(True) as db:
            db.execute('INSERT INTO left_events VALUES (?,?)', (event, tick))

    def add_right(self, event, tick):
        self._event(event, tick)
        with self._db(True) as db:
            if tick <= self._watermark(db):
                raise ValueError('right-side time already sealed')
            db.execute('INSERT INTO right_events VALUES (?,?)', (event, tick))

    def advance_right(self, tick):
        self._tick(tick)
        with self._db(True) as db:
            if tick < self._watermark(db):
                raise ValueError('cannot move watermark backward')
            ready = db.execute('SELECT l.id,l.tick FROM left_events l WHERE l.tick<=? '
                               'AND NOT EXISTS (SELECT 1 FROM pairs p WHERE p.id=l.id) ORDER BY l.tick,l.id',
                               (tick - self.radius,)).fetchall()
            results = []
            for event, moment in ready:
                closest = db.execute('SELECT id FROM right_events WHERE tick BETWEEN ? AND ? '
                                     'ORDER BY ABS(tick-?),tick,id LIMIT 1',
                                     (max(0, moment - self.radius), moment + self.radius, moment)).fetchone()
                pair = Pair(event, closest[0] if closest else None)
                db.execute('INSERT INTO pairs VALUES (?,?)', (pair.event, pair.match))
                results.append(pair)
            db.execute('UPDATE policy SET watermark=? WHERE id=1', (tick,))
            return tuple(results)

    def results(self):
        with self._db() as db:
            return tuple(Pair(*row) for row in db.execute('SELECT id,match FROM pairs ORDER BY id'))


# ---------------------------------------------------------------------------
# Exclusive correlation: reusable right archive + one-to-one matching
# ---------------------------------------------------------------------------

MIN_BODY, MAX_BODY = 1, 4096
MIN_CAPACITY, MAX_CAPACITY = 1, 32
MAX_BATCH = 32


@contextmanager
def _connect(path, write=False):
    with closing(sqlite3.connect(str(path), timeout=3)) as db, db:
        db.execute('PRAGMA foreign_keys=ON')
        db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
        yield db


def _tick63(value):
    if type(value) is not int or not 0 <= value <= MAX:
        raise ValueError('expected a nonnegative int64 tick')


def _event_id(value):
    if not isinstance(value, str) or not value:
        raise ValueError('expected a nonempty event ID')


class RightArchive:
    """Append-only archive of original right-event bodies with bounded retention."""

    def __init__(self, path, capacity):
        if type(capacity) is not int or not MIN_CAPACITY <= capacity <= MAX_CAPACITY:
            raise ValueError('capacity must be an int in [1,32]')
        self.path, self.capacity = str(path), capacity
        with _connect(self.path, write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS archive_policy (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'capacity INTEGER NOT NULL, next_seq INTEGER NOT NULL, reclaimed INTEGER NOT NULL)')
            db.execute('INSERT OR IGNORE INTO archive_policy VALUES(1,?,1,0)', (capacity,))
            stored = db.execute('SELECT capacity FROM archive_policy WHERE id=1').fetchone()
            if stored[0] != capacity:
                raise ValueError('capacity differs from the stored archive policy')
            db.execute('CREATE TABLE IF NOT EXISTS archive_records '
                       '(seq INTEGER PRIMARY KEY, event TEXT NOT NULL, tick INTEGER NOT NULL, body BLOB NOT NULL)')

    def append(self, event, tick, body):
        _event_id(event)
        _tick63(tick)
        if type(body) is not bytes or not MIN_BODY <= len(body) <= MAX_BODY:
            raise ValueError('body must be bytes of 1..4096 bytes')
        with _connect(self.path, write=True) as db:
            next_seq = db.execute('SELECT next_seq FROM archive_policy WHERE id=1').fetchone()[0]
            retained = db.execute('SELECT COUNT(*) FROM archive_records').fetchone()[0]
            if retained >= self.capacity:
                raise OverflowError('archive retention capacity reached')
            db.execute('INSERT INTO archive_records VALUES (?,?,?,?)', (next_seq, event, tick, body))
            db.execute('UPDATE archive_policy SET next_seq=? WHERE id=1', (next_seq + 1,))
            return next_seq, event, tick

    def records(self):
        with _connect(self.path) as db:
            return tuple((seq, event, tick, body) for seq, event, tick, body in
                         db.execute('SELECT seq,event,tick,body FROM archive_records ORDER BY seq'))

    def reclaim(self, join, through):
        if not isinstance(join, ExclusiveCorrelator):
            raise ValueError('reclaim requires the ExclusiveCorrelator bound to this archive')
        if str(join.path) != self.path:
            raise ValueError('the correlator is bound to a different archive')
        if type(through) is not int or through < 0:
            raise ValueError('through must be a nonnegative sequence number')
        with _connect(self.path, write=True) as db:
            # Compute the limit inside the same write transaction so the check
            # and the physical deletion can never observe different states.
            limit = join._reclaimable_locked(db)
            if through > limit:
                raise ValueError('reclaim request exceeds the reclaimable prefix')
            if through == 0:
                return 0
            cur = db.execute('DELETE FROM archive_records WHERE seq<=?', (through,))
            removed = cur.rowcount
            row = db.execute('SELECT reclaimed FROM archive_policy').fetchone()
            db.execute('UPDATE archive_policy SET reclaimed=? WHERE id=1', (max(through, row[0]),))
            return removed


class ExclusiveCorrelator:
    """One-to-one temporal correlation driven by archive headers, not bodies."""

    def __init__(self, path, radius):
        if type(radius) is not int or not 0 <= radius <= MAX:
            raise ValueError('expected nonnegative radius')
        self.path, self.radius = str(path), radius
        with _connect(self.path, write=True) as db:
            # The correlator is trusted to be paired with exactly one archive
            # living in the same database file.
            if db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='archive_policy'").fetchone() \
                    is None:
                raise ValueError('no trusted RightArchive found at this path')
            db.execute('CREATE TABLE IF NOT EXISTS x_policy (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'radius INTEGER NOT NULL, lw INTEGER NOT NULL, rw INTEGER NOT NULL, '
                       'left_batch INTEGER NOT NULL, right_batch INTEGER NOT NULL)')
            db.execute('INSERT OR IGNORE INTO x_policy VALUES(1,?,-1,-1,0,0)', (radius,))
            if db.execute('SELECT radius FROM x_policy').fetchone()[0] != radius:
                raise ValueError('radius differs from the stored policy')
            db.execute('CREATE TABLE IF NOT EXISTS x_left (id TEXT PRIMARY KEY, tick INTEGER NOT NULL, comp INTEGER)')
            db.execute('CREATE TABLE IF NOT EXISTS x_right (seq INTEGER PRIMARY KEY, id TEXT NOT NULL, '
                       'tick INTEGER NOT NULL, comp INTEGER)')
            db.execute('CREATE TABLE IF NOT EXISTS x_comp (id INTEGER PRIMARY KEY, sealed INTEGER NOT NULL, '
                       'opt_cost INTEGER, opt_card INTEGER)')
            db.execute('CREATE TABLE IF NOT EXISTS x_matches (left_id TEXT PRIMARY KEY, right_id TEXT NOT NULL, '
                       'confirmed INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS x_pairs (id TEXT PRIMARY KEY, match TEXT)')

    # -- intake -------------------------------------------------------------

    def add_left(self, event, tick):
        _event_id(event)
        _tick63(tick)
        with _connect(self.path, write=True) as db:
            lw, lb = db.execute('SELECT lw,left_batch FROM x_policy').fetchone()
            if tick <= lw:
                raise ValueError('left-side tick already sealed')
            if tick > MAX - self.radius:
                raise ValueError('event match window exceeds tick range')
            if lb >= MAX_BATCH:
                raise ValueError('at most 32 observations per side between advances')
            if db.execute('SELECT 1 FROM x_left WHERE id=?', (event,)).fetchone() is not None:
                raise ValueError('duplicate left event id')
            db.execute('INSERT INTO x_left (id,tick) VALUES (?,?)', (event, tick))
            db.execute('UPDATE x_policy SET left_batch=left_batch+1 WHERE id=1')

    def add_right(self, header):
        if not isinstance(header, (tuple, list)) or len(header) != 3:
            raise ValueError('header must be a (seq,event,tick) tuple')
        seq, event, tick = header
        if type(seq) is not int or seq <= 0:
            raise ValueError('invalid archive sequence in header')
        _event_id(event)
        _tick63(tick)
        with _connect(self.path, write=True) as db:
            rw, rb = db.execute('SELECT rw,right_batch FROM x_policy').fetchone()
            next_seq = db.execute('SELECT COALESCE(MAX(seq),0)+1 FROM x_right').fetchone()[0]
            if seq != next_seq:
                raise ValueError('right headers must arrive in archive sequence order without gaps')
            record = db.execute('SELECT event,tick FROM archive_records WHERE seq=?', (seq,)).fetchone()
            if record is None:
                raise ValueError('header has no readable original in the trusted archive')
            if record != (event, tick):
                raise ValueError('header does not match the archived original')
            if tick <= rw:
                raise ValueError('right-side tick already sealed')
            if tick > MAX - self.radius:
                raise ValueError('event match window exceeds tick range')
            if rb >= MAX_BATCH:
                raise ValueError('at most 32 observations per side between advances')
            if db.execute('SELECT 1 FROM x_right WHERE id=?', (event,)).fetchone() is not None:
                raise ValueError('duplicate right event id')
            db.execute('INSERT INTO x_right (seq,id,tick) VALUES (?,?,?)', (seq, event, tick))
            db.execute('UPDATE x_policy SET right_batch=right_batch+1 WHERE id=1')

    # -- watermarks ---------------------------------------------------------

    def advance(self, left, right):
        if type(left) is not int or type(right) is not int:
            raise ValueError('watermarks must be ints')
        if left < -1 or right < -1 or left > MAX or right > MAX:
            raise ValueError('watermark out of range')
        with _connect(self.path, write=True) as db:
            lw, rw = db.execute('SELECT lw,rw FROM x_policy').fetchone()
            if left < lw or right < rw:
                raise ValueError('cannot move a watermark backward')
            self._rebuild_components(db)
            published = self._seal_components(db, lw, rw, left, right)
            db.execute('UPDATE x_policy SET lw=?,rw=?,left_batch=0,right_batch=0 WHERE id=1', (left, right))
            return tuple(published)

    # -- manual confirmation ------------------------------------------------

    def confirm(self, left_id, right_id):
        _event_id(left_id)
        _event_id(right_id)
        with _connect(self.path, write=True) as db:
            left = db.execute('SELECT tick,comp FROM x_left WHERE id=?', (left_id,)).fetchone()
            right = db.execute('SELECT tick,comp,id FROM x_right WHERE id=?', (right_id,)).fetchone()
            if left is None or right is None:
                raise ValueError('unknown event id in confirmation')
            ltick, lcomp = left
            rtick, rcomp, rid = right
            if lcomp is None or rcomp is None or lcomp != rcomp or \
                    not db.execute('SELECT sealed FROM x_comp WHERE id=?', (lcomp,)).fetchone()[0]:
                raise ValueError('confirmation targets an unsealed component')
            if abs(ltick - rtick) > self.radius:
                raise ValueError('the requested pair is not a candidate edge')
            existing = db.execute('SELECT right_id,confirmed FROM x_matches WHERE left_id=?',
                                  (left_id,)).fetchone()
            if existing is not None:
                if existing[0] == rid:
                    # Repeating a confirmation (or upgrading an automatically
                    # published pair to a manual one) is always idempotent.
                    db.execute('UPDATE x_matches SET confirmed=1 WHERE left_id=?', (left_id,))
                    return ()
                raise ValueError('the left event already has an incompatible confirmation')
            if db.execute('SELECT 1 FROM x_matches WHERE right_id=?', (right_id,)).fetchone() is not None:
                raise ValueError('the right event is already assigned to another left event')
            # Tentatively insert, then verify the component still admits an
            # allocation achieving its first-sealed optimum.
            db.execute('INSERT INTO x_matches VALUES (?,?,1)', (left_id, rid))
            solver = self._solve(db, lcomp)
            opt = db.execute('SELECT opt_cost,opt_card FROM x_comp WHERE id=?', (lcomp,)).fetchone()
            if solver is None or solver['cost'] != opt[0] or solver['cardinality'] != opt[1]:
                db.execute('DELETE FROM x_matches WHERE left_id=?', (left_id,))
                raise ValueError('confirmation is incompatible with the component optimum')
            published = self._publish_forced(db, lcomp, solver)
            return tuple(published)

    def results(self):
        with _connect(self.path) as db:
            return tuple(Pair(*row) for row in db.execute('SELECT id,match FROM x_pairs ORDER BY id'))

    # -- reclamation --------------------------------------------------------

    def reclaimable(self):
        with _connect(self.path) as db:
            return self._reclaimable_locked(db)

    def _reclaimable_locked(self, db):
        kept = [row[0] for row in db.execute('SELECT seq FROM archive_records ORDER BY seq')]
        reclaimed = db.execute('SELECT reclaimed FROM archive_policy').fetchone()[0]
        if not kept:
            return reclaimed
        blocking = self._blocking_seqs(db)
        limit = reclaimed
        for seq in kept:
            if seq in blocking:
                break
            limit = seq
        return limit

    # -- component machinery ------------------------------------------------

    def _rebuild_components(self, db):
        """Recompute connected components over every still-open event.

        Sealed components can never gain members (their full match windows are
        past both watermarks), so they are left untouched. Open components are
        rebuilt from scratch each time, since newly arriving events can bridge
        several previously separate open components.
        """
        open_lefts = db.execute(
            'SELECT l.id,l.tick FROM x_left l LEFT JOIN x_comp c ON c.id=l.comp '
            'WHERE l.comp IS NULL OR c.sealed=0').fetchall()
        open_rights = db.execute(
            'SELECT r.seq,r.id,r.tick FROM x_right r LEFT JOIN x_comp c ON c.id=r.comp '
            'WHERE r.comp IS NULL OR c.sealed=0').fetchall()
        old_comp_ids = {row[0] for row in db.execute(
            'SELECT DISTINCT comp FROM x_left WHERE comp IS NOT NULL '
            'UNION SELECT DISTINCT comp FROM x_right WHERE comp IS NOT NULL')}
        sealed_ids = {row[0] for row in db.execute('SELECT id FROM x_comp WHERE sealed=1')}
        for cid in old_comp_ids - sealed_ids:
            db.execute('DELETE FROM x_comp WHERE id=?', (cid,))

        lefts = open_lefts
        rights = open_rights
        keys = [key for key, _ in lefts] + ['R%d' % seq for seq, _id, _tick in rights]
        parent = {key: key for key in keys}

        def find(x):
            while parent[x] != x:
                parent[x] = parent[parent[x]]
                x = parent[x]
            return x

        def union(a, b):
            ra, rb = find(a), find(b)
            if ra != rb:
                parent[rb] = ra

        rrows = [('R%d' % seq, tick) for seq, _id, tick in rights]
        for lk, lt in lefts:
            for rk, rt in rrows:
                if abs(lt - rt) <= self.radius:
                    union(lk, rk)
        groups = {}
        for key in parent:
            groups.setdefault(find(key), []).append(key)
        next_comp = db.execute('SELECT COALESCE(MAX(id),0)+1 FROM x_comp').fetchone()[0]
        for members in groups.values():
            cid = next_comp
            next_comp += 1
            db.execute('INSERT INTO x_comp (id,sealed) VALUES (?,0)', (cid,))
            for key in members:
                if key.startswith('R'):
                    db.execute('UPDATE x_right SET comp=? WHERE seq=?', (cid, int(key[1:])))
                else:
                    db.execute('UPDATE x_left SET comp=? WHERE id=?', (cid, key))

    def _is_closed(self, db, cid, lw, rw):
        # A component reaches its final state once no future event on either
        # side can join it. For a mixed component both opposing windows must be
        # sealed; a one-sided component is sealed by the opposite watermark.
        lmax = db.execute('SELECT MAX(tick) FROM x_left WHERE comp=?', (cid,)).fetchone()[0]
        rmax = db.execute('SELECT MAX(tick) FROM x_right WHERE comp=?', (cid,)).fetchone()[0]
        if lmax is not None and rmax is not None:
            boundary = max(lmax, rmax) + self.radius
            return lw >= boundary and rw >= boundary
        if lmax is not None:  # left-only: only a right event could join it
            return rw >= lmax + self.radius
        return lw >= rmax + self.radius  # right-only: only a left could join

    def _seal_components(self, db, old_lw, old_rw, new_lw, new_rw):
        # A component is finalized only on the advance that actually seals it.
        rows = db.execute('SELECT DISTINCT comp FROM x_left WHERE comp IS NOT NULL '
                          'UNION SELECT DISTINCT comp FROM x_right WHERE comp IS NOT NULL').fetchall()
        published = []
        for (cid,) in rows:
            if db.execute('SELECT sealed FROM x_comp WHERE id=?', (cid,)).fetchone()[0]:
                continue
            was_closed = self._is_closed(db, cid, old_lw, old_rw)
            is_closed = self._is_closed(db, cid, new_lw, new_rw)
            if is_closed and not was_closed:
                db.execute('UPDATE x_comp SET sealed=1 WHERE id=?', (cid,))
                solver = self._solve(db, cid)
                db.execute('UPDATE x_comp SET opt_cost=?,opt_card=? WHERE id=?',
                           (solver['cost'], solver['cardinality'], cid))
                published.extend(self._publish_forced(db, cid, solver))
        published.sort(key=lambda pair: pair.event)
        return published

    # -- optimization -------------------------------------------------------

    def _min_cost_match(self, lefts, rights, required, forbidden):
        """Maximum-cardinality, then minimum total |tick diff| matching.

        ``required`` maps a left index to the right index it must use;
        ``forbidden`` is a set of (left, right) candidate edges to exclude.
        Returns (cardinality, cost, assignment) where assignment maps each
        matched left to its right, or None when the requirements conflict.
        """
        nl, nr = len(lefts), len(rights)
        candidates = {}
        for i, (_lid, lt) in enumerate(lefts):
            for j, (_rid, rt) in enumerate(rights):
                if abs(lt - rt) <= self.radius and (i, j) not in forbidden:
                    candidates.setdefault(i, {})[j] = abs(lt - rt)

        # Validate the externally required edges before building the network.
        seen_rights = set()
        for i, j in required.items():
            if i not in candidates or j not in candidates[i] or j in seen_rights:
                return None
            seen_rights.add(j)

        # Explicit residual network: source -> free left -> free right -> sink,
        # plus backward edges that undo an existing match. Each edge carries
        # unit capacity; shortest augmenting paths minimize total cost.
        source = nl + nr
        sink = source + 1
        graph = [[] for _ in range(nl + nr + 2)]

        def edge(u, v, cost):
            graph[u].append([v, 1, cost, len(graph[v])])
            graph[v].append([u, 0, -cost, len(graph[u]) - 1])

        for i in range(nl):
            edge(source, i, 0)
        for j in range(nr):
            edge(nl + j, sink, 0)
        for i in candidates:
            for j, c in candidates[i].items():
                edge(i, nl + j, c)

        # Pre-flow the required matches along source -> i -> j -> sink.
        for i, j in required.items():
            for e in graph[source]:
                if e[0] == i:
                    e[1] = 0
                    graph[i][e[3]][1] = 0
            for e in graph[i]:
                if e[0] == nl + j and e[2] == candidates[i][j]:
                    e[1] = 0
                    graph[nl + j][e[3]][1] = 0
            for e in graph[nl + j]:
                if e[0] == sink:
                    e[1] = 0
                    graph[sink][e[3]][1] = 0

        inf = float('inf')
        total_cost = 0
        while True:
            dist = [inf] * (nl + nr + 2)
            prev = [None] * (nl + nr + 2)
            dist[source] = 0
            queue = [source]
            head = 0
            while head < len(queue):
                u = queue[head]
                head += 1
                for k, (v, cap, c, _rev) in enumerate(graph[u]):
                    if cap <= 0:
                        continue
                    nd = dist[u] + c
                    if nd < dist[v]:
                        dist[v] = nd
                        prev[v] = (u, k)
                        queue.append(v)
            if prev[sink] is None:
                break
            v = sink
            while v != source:
                u, k = prev[v]
                e = graph[u][k]
                e[1] -= 1
                graph[v][e[3]][1] += 1
                total_cost += e[2]
                v = u
        # Read the final assignment off saturated left -> right edges.
        assignment = dict(required)
        for i in range(nl):
            if i in required:
                continue
            for e in graph[i]:
                if nl <= e[0] < nl + nr and e[1] == 0:
                    assignment[i] = e[0] - nl
                    break
        base = sum(candidates[i][j] for i, j in required.items())
        return len(assignment), base + total_cost, assignment

    def _solve(self, db, cid):
        """Max-cardinality, then min total |delta| allocation for a component.

        Returns forced-outcome info, or None when stored confirmations admit
        no feasible allocation. Forced outcomes are found by recomputing the
        optimum with each candidate edge required or forbidden, which is exact
        and stays cheap for the 32-event-per-side batch limit.
        """
        lefts = db.execute('SELECT id,tick FROM x_left WHERE comp=? ORDER BY id', (cid,)).fetchall()
        rights = db.execute('SELECT id,tick FROM x_right WHERE comp=? ORDER BY id', (cid,)).fetchall()
        li = {lid: i for i, (lid, _) in enumerate(lefts)}
        ri = {rid: j for j, (rid, _) in enumerate(rights)}

        confirmed = db.execute(
            'SELECT m.left_id,m.right_id FROM x_matches m JOIN x_left l ON l.id=m.left_id '
            'WHERE l.comp=?', (cid,)).fetchall()
        required = {}
        for lid, rid in confirmed:
            if lid not in li or rid not in ri:
                return None
            i, j = li[lid], ri[rid]
            if i in required and required[i] != j:
                return None
            required[i] = j
        if len(set(required.values())) != len(required):
            return None

        baseline = self._min_cost_match(lefts, rights, required, set())
        if baseline is None:
            return None
        best_card, best_cost, _assignment = baseline

        possible = {i: set() for i in range(len(lefts))}
        for i, (lid, lt) in enumerate(lefts):
            if i in required:
                possible[i] = {required[i]}
                continue
            for j, (rid, rt) in enumerate(rights):
                if abs(lt - rt) <= self.radius:
                    trial = dict(required)
                    trial[i] = j
                    result = self._min_cost_match(lefts, rights, trial, set())
                    if result is not None and result[0] == best_card and result[1] == best_cost:
                        possible[i].add(j)
            # Can this left stay unmatched in some optimum?
            forbidden = {(i, j) for j in range(len(rights))
                         if abs(lt - rights[j][1]) <= self.radius}
            result = self._min_cost_match(lefts, rights, required, forbidden)
            if result is not None and result[0] == best_card and result[1] == best_cost:
                possible[i].add(None)
        return {'lefts': lefts, 'rights': rights, 'possible': possible,
                'cost': best_cost, 'cardinality': best_card}


    def _publish_forced(self, db, cid, solver):
        published = []
        if solver is None:
            return published
        for i, (lid, _lt) in enumerate(solver['lefts']):
            if db.execute('SELECT 1 FROM x_pairs WHERE id=?', (lid,)).fetchone() is not None:
                continue
            options = solver['possible'][i]
            if len(options) == 1:
                choice = next(iter(options))
                match = None if choice is None else solver['rights'][choice][0]
                pair = Pair(lid, match)
                db.execute('INSERT INTO x_pairs VALUES (?,?)', (pair.event, pair.match))
                if match is not None:
                    db.execute('INSERT OR IGNORE INTO x_matches VALUES (?,?,0)', (lid, match))
                published.append(pair)
        return published

    def _blocking_seqs(self, db):
        """Archive sequence numbers that must currently remain readable."""
        blocking = set()
        # Headers not yet ingested cannot be skipped over.
        archived = {row[0] for row in db.execute('SELECT seq FROM archive_records')}
        ingested = {row[0] for row in db.execute('SELECT seq FROM x_right')}
        blocking |= archived - ingested
        rows = db.execute('SELECT id,sealed FROM x_comp').fetchall()
        for cid, sealed in rows:
            if not sealed:
                for (seq,) in db.execute('SELECT seq FROM x_right WHERE comp=?', (cid,)).fetchall():
                    blocking.add(seq)
                continue
            # In a sealed component, a right original is needed only while it
            # can still be matched to a left whose result is not public in some
            # allocation consistent with the first-sealed optimum. The solver
            # enumerates exactly those still-possible outcomes.
            solver = self._solve(db, cid)
            if solver is None:
                for (seq,) in db.execute('SELECT seq FROM x_right WHERE comp=?', (cid,)).fetchall():
                    blocking.add(seq)
                continue
            needed_rights = set()
            for i, (lid, _lt) in enumerate(solver['lefts']):
                published = db.execute('SELECT 1 FROM x_pairs WHERE id=?', (lid,)).fetchone()
                if published is None:
                    needed_rights |= {j for j in solver['possible'][i] if j is not None}
            for j in needed_rights:
                rid = solver['rights'][j][0]
                seq = db.execute('SELECT seq FROM x_right WHERE id=?', (rid,)).fetchone()[0]
                blocking.add(seq)
        return blocking


# ---------------------------------------------------------------------------
# Clock-skew join: a batch of complete events related through one unknown
# rational affine clock G(t) = a*t + b, with 1/2 <= a <= 2.
# ---------------------------------------------------------------------------

CLOCK_MAX_EVENTS = 32
CLOCK_MAX_ANCHORS = 8
CLOCK_MAX_OPTIONS = 8
CLOCK_MAX_ANSWERS = 8


def _clock_event_batch(items, side):
    try:
        values = tuple(items)
    except TypeError as exc:
        raise ValueError(f'{side} events must be an iterable of (id, tick)') from exc
    if len(values) > CLOCK_MAX_EVENTS:
        raise ValueError(f'{side} events may contain at most {CLOCK_MAX_EVENTS} items')

    normalized = []
    seen_ids = set()
    for item in values:
        if not isinstance(item, (tuple, list)) or len(item) != 2:
            raise ValueError(f'each {side} event must be a (id, tick) pair')
        event_id, tick = item
        _event_id(event_id)
        _tick63(tick)
        if event_id in seen_ids:
            raise ValueError(f'duplicate {side} event id: {event_id!r}')
        seen_ids.add(event_id)
        normalized.append((event_id, tick))
    return tuple(normalized)


def _clock_anchor_batch(items):
    try:
        values = tuple(items)
    except TypeError as exc:
        raise ValueError('anchors must be an iterable of (t, lo, hi) triples') from exc
    if not 1 <= len(values) <= CLOCK_MAX_ANCHORS:
        raise ValueError('there must be 1..8 clock anchors')

    normalized = []
    for item in values:
        if not isinstance(item, (tuple, list)) or len(item) != 3:
            raise ValueError('each anchor must be a (t, lo, hi) triple')
        t, lo, hi = item
        _tick63(t)
        _tick63(lo)
        _tick63(hi)
        if lo > hi:
            raise ValueError('anchor lower bound must not exceed upper bound')
        normalized.append((t, lo, hi))
    return tuple(normalized)


def _clock_option_batch(options):
    try:
        values = tuple(options)
    except TypeError as exc:
        raise ValueError('calibration options must be an iterable of (t, h) pairs') from exc
    if not 1 <= len(values) <= CLOCK_MAX_OPTIONS:
        raise ValueError('there must be 1..8 calibration options')

    normalized = []
    seen = set()
    for item in values:
        if not isinstance(item, (tuple, list)) or len(item) != 2:
            raise ValueError('each calibration option must be a (t, h) pair')
        t, h = item
        _tick63(t)
        _tick63(h)
        option = (t, h)
        if option in seen:
            raise ValueError('calibration options must be distinct (t, h) pairs')
        seen.add(option)
        normalized.append(option)
    return tuple(normalized)


def _linear_feasible(constraints):
    """Check existence of rational (a, b) for integer linear constraints.

    Each constraint is ``(A, B, C, strict)`` and means
    ``A*a + B*b + C >= 0``; with ``strict=True`` it means ``> 0``.
    Fourier-Motzkin elimination removes ``b`` using integer scaling.  The
    remaining one-dimensional rational interval is intersected exactly, so
    large int64-scale values do not go through floating point.
    """
    a_constraints = []
    positive_b = []  # (A, C, strict, B), B > 0
    negative_b = []  # (A, C, strict, B), B < 0

    for raw_a, raw_b, raw_c, strict in constraints:
        a_coef = int(raw_a)
        b_coef = int(raw_b)
        c_coef = int(raw_c)
        strict = bool(strict)
        if b_coef == 0:
            a_constraints.append((a_coef, c_coef, strict))
        elif b_coef > 0:
            positive_b.append((a_coef, c_coef, strict, b_coef))
        else:
            negative_b.append((a_coef, c_coef, strict, b_coef))

    # Eliminate b from every opposite-sign pair.  Both multipliers are
    # positive, so strict/closed semantics are preserved.
    for pos_a, pos_c, pos_strict, pos_b in positive_b:
        for neg_a, neg_c, neg_strict, neg_b in negative_b:
            pos_scale = -neg_b
            neg_scale = pos_b
            a_constraints.append((
                pos_scale * pos_a + neg_scale * neg_a,
                pos_scale * pos_c + neg_scale * neg_c,
                pos_strict or neg_strict,
            ))

    low = None  # (Fraction, strict): a >= value or a > value
    high = None  # (Fraction, strict): a <= value or a < value
    for coef_a, coef_c, strict in a_constraints:
        if coef_a == 0:
            if strict:
                if coef_c <= 0:
                    return False
            elif coef_c < 0:
                return False
            continue

        boundary = Fraction(-coef_c, coef_a)
        if coef_a > 0:
            candidate = (boundary, strict)
            if low is None or boundary > low[0]:
                low = candidate
            elif boundary == low[0] and strict:
                low = (boundary, True)
        else:
            candidate = (boundary, strict)
            if high is None or boundary < high[0]:
                high = candidate
            elif boundary == high[0] and strict:
                high = (boundary, True)

    if low is None or high is None:
        return True

    low_value, low_strict = low
    high_value, high_strict = high
    if low_value < high_value:
        return True
    if low_value > high_value:
        return False
    # At equality the single point works only when both endpoint relations
    # are closed.
    return not (low_strict or high_strict)


def _clock_base_constraints(anchors):
    # 1/2 <= a <= 2, expressed with integer coefficients.
    constraints = [(2, 0, -1, False), (-1, 0, 2, False)]
    for t, lo, hi in anchors:
        # lo <= t*a + b
        constraints.append((t, 1, -lo, False))
        # t*a + b <= hi
        constraints.append((-t, -1, hi, False))
    return constraints


def _clock_published(constraints, lefts, rights, radius):
    """Return the Pair outcomes that are forced over every feasible clock."""
    # A positive slope preserves right-tick order.  At one tick, equal
    # deviations are broken by the lexicographically smallest event ID.
    best_id_at_tick = {}
    for right_id, right_tick in rights:
        current = best_id_at_tick.get(right_tick)
        if current is None or right_id < current:
            best_id_at_tick[right_tick] = right_id
    groups = tuple(sorted(best_id_at_tick.items()))  # ((tick, id), ...)

    published = []
    for left_id, left_tick in lefts:
        possible = set()
        group_count = len(groups)

        if group_count == 0:
            possible.add(Pair(left_id, None))
        else:
            def feasible(extra_constraints):
                return _linear_feasible(constraints + extra_constraints)

            first_tick, first_id = groups[0]
            last_tick, last_id = groups[-1]

            # All mapped right times are at or after L: group 0 is nearest.
            if feasible([
                (first_tick, 1, -left_tick, False),       # G(r0) >= L
                (-first_tick, -1, left_tick + radius, False),  # G(r0) <= L+R
            ]):
                possible.add(Pair(left_id, first_id))
            if feasible([
                (first_tick, 1, -(left_tick + radius), True),  # G(r0) > L+R
            ]):
                possible.add(Pair(left_id, None))

            # All mapped right times are at or before L: the last group is
            # nearest on that side.
            if feasible([
                (-last_tick, -1, left_tick, False),        # L >= G(rlast)
                (last_tick, 1, radius - left_tick, False),  # G(rlast) >= L-R
            ]):
                possible.add(Pair(left_id, last_id))
            if feasible([
                (-last_tick, -1, left_tick - radius, True),  # L-R > G(rlast)
            ]):
                possible.add(Pair(left_id, None))

            # L lies between adjacent distinct right-tick groups q and q+1.
            for q in range(group_count - 1):
                q_tick, q_id = groups[q]
                s_tick, s_id = groups[q + 1]

                in_interval = [
                    (-q_tick, -1, left_tick, False),       # L >= G(rq)
                    (s_tick, 1, -left_tick, False),        # G(rs) >= L
                ]

                # Predecessor q is selected: it is inside the radius and its
                # distance is no greater than the successor's.  At equality
                # the earlier right tick wins.
                q_selected = in_interval + [
                    (q_tick, 1, radius - left_tick, False),  # G(rq) >= L-R
                    (q_tick + s_tick, 2, -2 * left_tick, False),
                    # G(rq) + G(rs) >= 2L  <=>  d_q <= d_s
                ]
                if feasible(q_selected):
                    possible.add(Pair(left_id, q_id))

                # Successor s is selected only when strictly closer; an
                # equidistant tie is resolved in favor of earlier q.
                s_selected = in_interval + [
                    (-s_tick, -1, left_tick + radius, False),  # G(rs) <= L+R
                    (-(q_tick + s_tick), -2, 2 * left_tick, True),
                    # 2L > G(rq) + G(rs)  <=>  d_s < d_q
                ]
                if feasible(s_selected):
                    possible.add(Pair(left_id, s_id))

                # Both adjacent candidates are outside the closed radius;
                # every farther right event is then outside as well.
                unmatched = [
                    (-q_tick, -1, left_tick - radius, True),  # L-R > G(rq)
                    (s_tick, 1, -(left_tick + radius), True),  # G(rs) > L+R
                ]
                if feasible(unmatched):
                    possible.add(Pair(left_id, None))

        if len(possible) == 1:
            published.append(next(iter(possible)))

    return tuple(sorted(published, key=lambda pair: pair.event))


class ClockJoin:
    """Cross-clock nearest-neighbor join whose affine clock is uncertain.

    The batch is complete: every supplied left and right event is considered
    together.  A Pair is published only when the per-left deterministic choice
    is identical for every rational affine clock satisfying all anchors and
    accepted calibration answers.
    """

    def __init__(self, left, right, radius, anchors):
        if type(radius) is not int or not 0 <= radius <= MAX:
            raise ValueError('expected a nonnegative int64 radius')
        self.radius = radius
        self.lefts = _clock_event_batch(left, 'left')
        self.rights = _clock_event_batch(right, 'right')
        self.anchors = _clock_anchor_batch(anchors)

        self._constraints = _clock_base_constraints(self.anchors)
        if not _linear_feasible(self._constraints):
            raise ValueError('clock anchors are contradictory')

        self._results = _clock_published(
            self._constraints, self.lefts, self.rights, self.radius)
        self._accepted_answers = 0

    def results(self):
        """Return all forced Pair results, sorted by left event ID."""
        return self._results

    def calibrate(self, options, measure):
        """Choose one binary probe, call ``measure`` once, and apply answer.

        The probe maximizing the worst-case number of newly publishable pairs
        is selected; ties use lexicographically smallest ``(t, h)``.
        The callback is invoked exactly once.  Invalid or contradictory
        answers leave all constraints and published results unchanged.
        """
        if not callable(measure):
            raise ValueError('measure must be callable')
        if self._accepted_answers >= CLOCK_MAX_ANSWERS:
            raise ValueError('at most 8 calibration answers are accepted per ClockJoin')

        candidates = _clock_option_batch(options)
        old_ids = {pair.event for pair in self._results}

        chosen = None
        chosen_worst = -1
        chosen_branch_results = None

        # candidates are already validated, but sort explicitly so the strict
        # greater-than update below implements lexicographic tie breaking.
        for option in sorted(candidates, key=lambda item: (item[0], item[1])):
            probe_t, threshold = option
            branch_results = {}
            worst_new = None

            for answer in (True, False):
                if answer:
                    # G(t) < h
                    extra = [(-probe_t, -1, threshold, True)]
                else:
                    # Negation of G(t) < h is G(t) >= h on the real line.
                    extra = [(probe_t, 1, -threshold, False)]

                branch_constraints = self._constraints + extra
                if not _linear_feasible(branch_constraints):
                    continue

                branch_published = _clock_published(
                    branch_constraints, self.lefts, self.rights, self.radius)
                new_count = sum(
                    1 for pair in branch_published if pair.event not in old_ids)
                branch_results[answer] = branch_published
                if worst_new is None or new_count < worst_new:
                    worst_new = new_count

            # Every consistent current clock makes at least one side of a
            # total-order query feasible.
            if worst_new is None:
                raise ValueError('calibration options have no feasible answer')

            if worst_new > chosen_worst:
                chosen = option
                chosen_worst = worst_new
                chosen_branch_results = branch_results

        answer = measure(chosen[0], chosen[1])
        if type(answer) is not bool:
            raise ValueError('calibration measure must return a Python bool')

        if answer is True:
            answer_constraint = [(-chosen[0], -1, chosen[1], True)]
        else:
            answer_constraint = [(chosen[0], 1, -chosen[1], False)]

        new_constraints = self._constraints + answer_constraint
        if not _linear_feasible(new_constraints):
            raise ValueError('calibration answer contradicts the current clock constraints')

        # Selection already evaluated this exact feasible branch; reuse its
        # sorted forced results instead of solving the same arrangement twice.
        new_results = chosen_branch_results.get(answer)
        if new_results is None:
            new_results = _clock_published(
                new_constraints, self.lefts, self.rights, self.radius)
        added = tuple(pair for pair in new_results if pair.event not in old_ids)

        self._constraints = new_constraints
        self._results = new_results
        self._accepted_answers += 1
        return chosen, added
