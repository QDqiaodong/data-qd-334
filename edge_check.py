"""Edge cases called out explicitly by the specification."""
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from correlation import Correlator, Pair, RightArchive, ExclusiveCorrelator


class LegacyReuseTests(unittest.TestCase):
    def test_right_event_reused_and_late_left_at_same_watermark(self):
        # The original Correlator keeps all of its old semantics.
        with TemporaryDirectory() as temp:
            core = Correlator(Path(temp) / 'old.db', 2)
            core.add_left('a', 5)
            core.add_right('r', 6)
            self.assertEqual(core.advance_right(7), (Pair('a', 'r'),))
            # A late left settles against the same reusable right; its window
            # closes only once the watermark reaches tick + radius.
            core.add_left('late', 6)
            self.assertEqual(core.advance_right(7), ())
            self.assertEqual(core.advance_right(8), (Pair('late', 'r'),))
            self.assertEqual(core.results(), (Pair('a', 'r'), Pair('late', 'r')))


class EdgeCaseTests(unittest.TestCase):
    def _store(self, temp, name='s.db', capacity=32, radius=2):
        path = Path(temp) / name
        archive = RightArchive(path, capacity)
        core = ExclusiveCorrelator(path, radius)
        return path, archive, core

    def test_correlator_requires_existing_archive(self):
        with TemporaryDirectory() as temp:
            with self.assertRaises(ValueError):
                ExclusiveCorrelator(Path(temp) / 'never.db', 2)

    def test_header_must_match_archived_original(self):
        with TemporaryDirectory() as temp:
            path, archive, core = self._store(temp)
            archive.append('r', 5, b'body')
            with self.assertRaises(ValueError):
                core.add_right((1, 'forged', 5))
            with self.assertRaises(ValueError):
                core.add_right((1, 'r', 6))
            # The forged header wrote nothing.
            self.assertEqual(core.results(), ())

    def test_reclaim_rejects_foreign_correlator_and_bad_arguments(self):
        with TemporaryDirectory() as temp:
            path1, arc1, core1 = self._store(temp, 'a.db')
            _p2, _arc2, core2 = self._store(temp, 'b.db')
            with self.assertRaises(ValueError):
                arc1.reclaim(core2, 1)
            with self.assertRaises(ValueError):
                arc1.reclaim('not-a-correlator', 1)
            with self.assertRaises(ValueError):
                arc1.reclaim(core1, -1)

    def test_invalid_watermarks_and_ticks(self):
        with TemporaryDirectory() as temp:
            path, archive, core = self._store(temp)
            with self.assertRaises(ValueError):
                core.advance(-2, 0)
            with self.assertRaises(ValueError):
                core.advance(0, 1.5)
            core.advance(5, 5)
            with self.assertRaises(ValueError):
                core.advance(4, 5)
            with self.assertRaises(ValueError):
                core.add_left('x', 5)  # sealed tick (closed interval)
            with self.assertRaises(ValueError):
                core.add_left('', 6)
            with self.assertRaises(ValueError):
                core.add_left(7, 6)

    def test_duplicate_ids_on_each_side_rejected(self):
        with TemporaryDirectory() as temp:
            path, archive, core = self._store(temp)
            h1 = archive.append('dup', 10, b'a')
            h2 = archive.append('other', 12, b'b')
            core.add_right(h1)
            core.add_right(h2)
            with self.assertRaises(ValueError):
                core.add_right((3, 'dup', 14))
            core.add_left('same', 11)
            with self.assertRaises(ValueError):
                core.add_left('same', 13)

    def test_confirm_requires_sealed_component_and_free_right(self):
        with TemporaryDirectory() as temp:
            path, archive, core = self._store(temp)
            h = {n: archive.append(n, t, b'x') for n, t in [('r0', 0), ('r3', 3)]}
            core.add_left('l2', 2)
            core.add_left('l4b', 4)  # both within radius 2 of r3@3
            core.add_right(h['r0'])
            core.add_right(h['r3'])
            # Not sealed yet: watermarks still -1.
            with self.assertRaises(ValueError):
                core.confirm('l2', 'r0')
            core.advance(10, 10)
            # The unique full-cardinality optimum is published automatically.
            self.assertEqual(core.results(), (Pair('l2', 'r0'), Pair('l4b', 'r3')))
            # Repeating a published pair is idempotent.
            self.assertEqual(core.confirm('l2', 'r0'), ())
            with self.assertRaises(ValueError):
                core.confirm('l4b', 'r0')  # r0 already assigned to l2
            with self.assertRaises(ValueError):
                core.confirm('l2', 'r3')  # would break the optimum

    def test_unmatched_left_publishes_none_when_forced(self):
        with TemporaryDirectory() as temp:
            path, archive, core = self._store(temp, radius=1)
            core.add_left('lonely', 50)
            h = archive.append('far', 100, b'x')
            core.add_right(h)
            # Distinct components; both seal once watermarks pass the windows.
            published = core.advance(102, 102)
            self.assertEqual(published, (Pair('lonely', None),))

    def test_sequence_numbers_never_reused_after_reclaim(self):
        with TemporaryDirectory() as temp:
            path, archive, core = self._store(temp, capacity=2)
            s1 = archive.append('a', 0, b'a')[0]
            archive.append('b', 1, b'b')
            core.add_right((1, 'a', 0))
            core.add_right((2, 'b', 1))
            core.advance(10, 10)
            self.assertEqual(archive.reclaim(core, 2), 2)
            seq, _e, _t = archive.append('c', 2, b'c')
            self.assertEqual(seq, 3)  # not 1

    def test_radius_zero_requires_identical_tick(self):
        with TemporaryDirectory() as temp:
            path, archive, core = self._store(temp, radius=0)
            h = archive.append('r', 7, b'x')
            core.add_left('exact', 7)
            core.add_left('off', 8)
            core.add_right(h)
            core.advance(10, 10)
            self.assertEqual(dict((p.event, p.match) for p in core.results()),
                             {'exact': 'r', 'off': None})

    def test_components_merge_across_advances_before_sealing(self):
        with TemporaryDirectory() as temp:
            path, archive, core = self._store(temp, radius=5)
            core.add_left('l0', 0)
            core.add_right(archive.append('r10', 10, b'x'))
            self.assertEqual(core.advance(2, 2), ())  # neither component seals
            core.add_left('l5', 5)
            core.add_right(archive.append('r5', 5, b'y'))
            # The late events merge the two open components into one. Its
            # maximum-cardinality allocation (two pairs) is the optimum and is
            # forced once sealed even though two equal-cost pairings exist.
            published = core.advance(20, 20)
            self.assertEqual(len(published), 2)
            self.assertTrue(all(p.match is not None for p in published))
            # A confirmation that contradicts the immutable public result fails.
            with self.assertRaises(ValueError):
                core.confirm('l5', 'r5')


if __name__ == '__main__':
    unittest.main(verbosity=2)
