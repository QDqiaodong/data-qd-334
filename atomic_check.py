"""Rollback atomicity and int64 boundary checks."""
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from correlation import MAX, Pair, RightArchive, ExclusiveCorrelator


class AtomicityTests(unittest.TestCase):
    def test_rejected_confirmation_rolls_back_everything(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'r.db'
            arc = RightArchive(path, 16)
            core = ExclusiveCorrelator(path, 2)
            hs = {n: arc.append(n, t, b'x') for n, t in
                  [('r0', 0), ('r3', 3), ('r5', 5), ('r8', 8)]}
            for n, t in [('l2', 2), ('l4', 4), ('l6', 6)]:
                core.add_left(n, t)
            for n in ('r0', 'r3', 'r5', 'r8'):
                core.add_right(hs[n])
            core.advance(10, 10)
            core.confirm('l2', 'r0')
            with sqlite3.connect(path) as db:
                before = db.execute('SELECT * FROM x_matches ORDER BY left_id').fetchall()
            with self.assertRaises(ValueError):
                core.confirm('l6', 'r8')  # jointly infeasible optimum
            with sqlite3.connect(path) as db:
                after = db.execute('SELECT * FROM x_matches ORDER BY left_id').fetchall()
            self.assertEqual(before, after)

    def test_reclaim_failure_deletes_nothing(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'a.db'
            arc = RightArchive(path, 8)
            core = ExclusiveCorrelator(path, 2)
            for n, t in [('x', 0), ('u', 13)]:
                core.add_right(arc.append(n, t, b'body'))
            core.add_left('a', 2)
            core.advance(3, 4)  # component still open: nothing reclaimable
            surviving = arc.records()
            with self.assertRaises(ValueError):
                arc.reclaim(core, 1)
            self.assertEqual(arc.records(), surviving)

    def test_int63_window_overflow_rejected(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'b.db'
            RightArchive(path, 4)
            core = ExclusiveCorrelator(path, 5)
            with self.assertRaises(ValueError):
                core.add_left('edge', MAX - 3)  # tick + radius exceeds MAX
            core.add_left('ok', MAX - 5)
            h = RightArchive(path, 4).append('r', MAX - 5, b'x')
            core.add_right(h)

    def test_max_tick_accepted_and_persists(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'c.db'
            arc = RightArchive(path, 4)
            core = ExclusiveCorrelator(path, 0)
            h = arc.append('r', MAX, b'x')
            core.add_left('l', MAX)
            core.add_right(h)
            core.advance(MAX, MAX)
            self.assertEqual(core.results(), (Pair('l', 'r'),))
            core = ExclusiveCorrelator(path, 0)
            self.assertEqual(core.results(), (Pair('l', 'r'),))


if __name__ == '__main__':
    unittest.main(verbosity=2)
