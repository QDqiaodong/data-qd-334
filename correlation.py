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
