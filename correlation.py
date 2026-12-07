"""Finalize nearest-time event pairs only after the right-side watermark."""
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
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
