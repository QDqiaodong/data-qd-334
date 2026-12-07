"""Scenario walkthrough from the specification (manual assertions)."""
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from correlation import Pair, RightArchive, ExclusiveCorrelator


def body(tag):
    return ('body-' + tag).encode()


class ScenarioOne(unittest.TestCase):
    def test_full_lifecycle(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'store.db'
            archive = RightArchive(path, 8)
            core = ExclusiveCorrelator(path, 2)

            headers = {}
            for name, tick in [('x', 0), ('u', 13), ('y', 3), ('z', 24), ('p', 21), ('q', 23)]:
                seq, event, _ = archive.append(name, tick, body(name))
                headers[name] = (seq, event, tick)
            self.assertEqual([h[0] for h in headers.values()], [1, 2, 3, 4, 5, 6])
            self.assertEqual(archive.records()[0], (1, 'x', 0, body('x')))

            core.add_left('a', 2)
            core.add_right(headers['x'])
            for name in ('u', 'y', 'z', 'p', 'q'):
                core.add_right(headers[name])
            self.assertEqual(core.advance(3, 4), ())
            self.assertEqual(core.results(), ())
            self.assertEqual(core.reclaimable(), 0)

            core.add_left('b', 4)
            core.add_left('c', 12)
            core.add_left('d', 12)
            core.add_left('e', 22)
            published = core.advance(26, 26)
            self.assertEqual(published, (Pair('a', 'x'), Pair('b', 'y')))
            self.assertEqual(core.reclaimable(), 1)

            out = core.confirm('c', 'u')
            self.assertEqual(out, (Pair('c', 'u'), Pair('d', None)))
            with self.assertRaises(ValueError):
                core.confirm('d', 'u')
            with self.assertRaises(ValueError):
                core.confirm('e', 'z')
            self.assertEqual(core.reclaimable(), 4)

            surviving = [r[0] for r in archive.records()]
            with self.assertRaises(ValueError):
                archive.reclaim(core, 5)
            # Failed reclaim must leave every original physically intact.
            self.assertEqual([r[0] for r in archive.records()], surviving)

            removed = archive.reclaim(core, 4)
            self.assertEqual(removed, 4)
            remaining = archive.records()
            seqs = {r[0] for r in remaining}
            self.assertEqual(seqs, {5, 6})
            self.assertEqual({r[1] for r in remaining}, {'p', 'q'})
            self.assertTrue(all(r[3] == body(r[1]) for r in remaining))
            # Reclaiming an already reclaimed prefix is a repeatable no-op.
            self.assertEqual(archive.reclaim(core, 2), 0)
            # Writes continue and sequence numbers are never reused.
            seq, event, tick = archive.append('w', 30, body('w'))
            self.assertEqual((seq, event, tick), (7, 'w', 30))

            # Reopen: state survives and prior results stay readable.
            archive = RightArchive(path, 8)
            core = ExclusiveCorrelator(path, 2)
            prior = core.results()
            self.assertEqual(prior, (Pair('a', 'x'), Pair('b', 'y'), Pair('c', 'u'), Pair('d', None)))
            self.assertEqual(core.confirm('e', 'p'), (Pair('e', 'p'),))
            self.assertEqual(archive.reclaim(core, 6), 2)  # p and q still present
            self.assertEqual(core.results(), (Pair('a', 'x'), Pair('b', 'y'), Pair('c', 'u'),
                                              Pair('d', None), Pair('e', 'p')))
            self.assertEqual(archive.reclaim(core, 6), 0)
            self.assertEqual(core.reclaimable(), 6)


class ScenarioTwo(unittest.TestCase):
    def test_confirmations_that_jointly_raise_total_deviation_are_refused(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'store2.db'
            archive = RightArchive(path, 16)
            core = ExclusiveCorrelator(path, 2)
            headers = {}
            for name, tick in [('r0', 0), ('r3', 3), ('r5', 5), ('r8', 8)]:
                headers[name] = archive.append(name, tick, body(name))
            for name, tick in [('l2', 2), ('l4', 4), ('l6', 6)]:
                core.add_left(name, tick)
            for name in ('r0', 'r3', 'r5', 'r8'):
                core.add_right(headers[name])
            # One component; optimum cardinality 3, minimum total deviation 4.
            self.assertEqual(core.advance(10, 10), ())
            # Confirming l2->r0 cascades: the optimum-preserving allocations
            # then force l4->r3 and l6->r5 as well.
            self.assertEqual(core.confirm('l2', 'r0'),
                             (Pair('l2', 'r0'), Pair('l4', 'r3'), Pair('l6', 'r5')))
            # l6->r8 jointly with l2->r0 would raise the total deviation, so it
            # is rejected even though l6's public result is already fixed.
            with self.assertRaises(ValueError):
                core.confirm('l6', 'r8')
            # Repeating the accepted confirmation is allowed and adds nothing.
            self.assertEqual(core.confirm('l2', 'r0'), ())
            self.assertEqual(core.results(), (Pair('l2', 'r0'), Pair('l4', 'r3'), Pair('l6', 'r5')))


class Guardrails(unittest.TestCase):
    def test_archive_limits_and_validation(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'a.db'
            archive = RightArchive(path, 2)
            h1 = archive.append('e1', 1, b'x')
            archive.append('e2', 2, b'yy')
            with self.assertRaises(OverflowError):
                archive.append('e3', 3, b'z')
            # Overflow must not consume a sequence number.
            self.assertEqual(h1[0], 1)
            with self.assertRaises(ValueError):
                RightArchive(path, 3)
            with self.assertRaises(ValueError):
                archive.append('e4', 4, b'')
            with self.assertRaises(ValueError):
                archive.append('e5', 4, b'x' * 4097)
            with self.assertRaises(ValueError):
                RightArchive(Path(temp) / 'bad.db', 0)
            with self.assertRaises(ValueError):
                RightArchive(Path(temp) / 'bad2.db', 33)

    def test_correlator_input_rules(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'c.db'
            RightArchive(path, 16)
            with self.assertRaises(ValueError):
                ExclusiveCorrelator(Path(temp) / 'missing.db', 2)
            core = ExclusiveCorrelator(path, 2)
            h = RightArchive(path, 16).append('r', 5, b'r')
            core.add_right(h)
            core.add_left('l', 3)
            with self.assertRaises(ValueError):
                core.add_right((h[0] + 5, 'r2', 6))  # sequence gap
            with self.assertRaises(ValueError):
                core.add_left('l', 4)               # duplicate id
            core.advance(4, 6)
            with self.assertRaises(ValueError):
                core.add_left('l2', 4)              # sealed tick
            with self.assertRaises(ValueError):
                core.advance(3, 6)                  # backward left watermark
            with self.assertRaises(ValueError):
                core.advance(4, 5)                  # backward right watermark
            with self.assertRaises(ValueError):
                core.confirm('l', 'ghost')          # unknown right id

    def test_batch_limit_and_reclaim_guard(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'd.db'
            archive = RightArchive(path, 32)
            core = ExclusiveCorrelator(path, 2)
            for i in range(32):
                core.add_left('l%d' % i, 100 + 2 * i)
            with self.assertRaises(ValueError):
                core.add_left('l32', 200)
            headers = []
            for i in range(32):
                headers.append(archive.append('r%d' % i, 1000 + 2 * i, b'r'))
            with self.assertRaises(OverflowError):
                archive.append('r32', 1100, b'r')  # archive itself is full
            for i in range(32):
                core.add_right(headers[i])
            with self.assertRaises(ValueError):
                # 33rd header in the same sealed batch is rejected.
                core.add_right((33, 'r32', 1100))
            core.advance(1300, 1300)  # counters reset; all components sealed
            # After the advance every right-only component is sealed and has no
            # unpublished left depending on it, so all originals are reclaimable.
            self.assertEqual(core.reclaimable(), 32)
            core.add_left('again', 1400)  # accepted after advance
            with self.assertRaises(ValueError):
                archive.reclaim(object(), 1)


if __name__ == '__main__':
    unittest.main(verbosity=2)
