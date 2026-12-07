"""Property tests: brute-force oracle cross-checks the incremental solver."""
import itertools
import random
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from correlation import Pair, RightArchive, ExclusiveCorrelator


def brute_force(lefts, rights, radius, required):
    """Return (max_card, min_cost, {left_index: set(right or None)}), or None."""
    nl, nr = len(lefts), len(rights)
    choices = [[None] + [j for j in range(nr)
                         if abs(lefts[i][1] - rights[j][1]) <= radius]
               for i in range(nl)]
    best_card, best_cost = -1, None
    optima = []
    for alloc_tuple in itertools.product(*choices):
        alloc = dict(enumerate(alloc_tuple))
        if any(alloc.get(i) != j for i, j in required.items()):
            continue
        used = [j for j in alloc.values() if j is not None]
        if len(used) != len(set(used)):  # each right used at most once
            continue
        card = len(used)
        cost = sum(abs(lefts[i][1] - rights[j][1]) for i, j in alloc.items() if j is not None)
        if card > best_card or (card == best_card and (best_cost is None or cost < best_cost)):
            best_card, best_cost, optima = card, cost, [alloc]
        elif card == best_card and cost == best_cost:
            optima.append(alloc)
    if not optima:
        return None
    options = {i: set() for i in range(nl)}
    for alloc in optima:
        for i, j in alloc.items():
            options[i].add(j)
    return best_card, best_cost, options


class SolverOracleTests(unittest.TestCase):
    def test_matches_brute_force_on_random_components(self):
        rng = random.Random(20261207)
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'o.db'
            RightArchive(path, 32)
            core = ExclusiveCorrelator(path, 3)
            import sqlite3
            db = sqlite3.connect(path)
            for trial in range(40):
                nl = rng.randint(1, 6)
                nr = rng.randint(1, 6)
                lefts = [('l%d' % i, rng.randint(0, 20)) for i in range(nl)]
                rights = [('r%d' % j, rng.randint(0, 20)) for j in range(nr)]
                required = {}
                if rng.random() < 0.5 and nl and nr:
                    i = rng.randrange(nl)
                    js = [j for j in range(nr) if abs(lefts[i][1] - rights[j][1]) <= 3]
                    if js:
                        required[i] = rng.choice(js)
                got = core._min_cost_match(lefts, rights, required, set())
                card, cost, _ = got
                bcard, bcost, options = brute_force(lefts, rights, 3, required)
                self.assertEqual(card, bcard, (lefts, rights, required))
                self.assertEqual(cost, bcost, (lefts, rights, required))
                # Forced-outcome oracle via edge enumeration.
                possible = {i: set() for i in range(nl)}
                for i in range(nl):
                    if i in required:
                        possible[i] = {required[i]}
                        continue
                    for j in range(nr):
                        trial_req = dict(required)
                        trial_req[i] = j
                        r = core._min_cost_match(lefts, rights, trial_req, set())
                        if r and r[0] == bcard and r[1] == bcost:
                            possible[i].add(j)
                    forb = {(i, j) for j in range(nr) if abs(lefts[i][1] - rights[j][1]) <= 3}
                    r = core._min_cost_match(lefts, rights, required, forb)
                    if r and r[0] == bcard and r[1] == bcost:
                        possible[i].add(None)
                self.assertEqual(possible, options, (lefts, rights, required))
            db.close()

    def test_results_are_immutable_and_sorted_after_reopen(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'p.db'
            arc = RightArchive(path, 16)
            core = ExclusiveCorrelator(path, 5)
            hs = [arc.append('r%d' % j, j * 4, b'b') for j in range(4)]
            for name, tick in [('z', 1), ('a', 2), ('m', 9)]:
                core.add_left(name, tick)
            for h in hs:
                core.add_right(h)
            first = core.advance(50, 50)
            ids = [p.event for p in core.results()]
            self.assertEqual(ids, sorted(ids))
            core = ExclusiveCorrelator(path, 5)
            self.assertEqual(core.results(), tuple(sorted(core.results(), key=lambda p: p.event)))
            self.assertEqual(set(core.results()), set(first))

    def test_failed_confirmation_leaves_no_partial_state(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / 'f.db'
            arc = RightArchive(path, 16)
            core = ExclusiveCorrelator(path, 2)
            hs = {n: arc.append(n, t, b'x') for n, t in [('r0', 0), ('r8', 8)]}
            core.add_left('l2', 2)
            core.add_right(hs['r0'])
            core.add_right(hs['r8'])
            core.advance(10, 10)
            before = core.results()
            with self.assertRaises(ValueError):
                core.confirm('l2', 'r8')  # not even a candidate
            self.assertEqual(core.results(), before)
            # A valid confirmation still works afterwards.
            core.confirm('l2', 'r0')
            self.assertEqual(core.results(), (Pair('l2', 'r0'),))


if __name__ == '__main__':
    unittest.main(verbosity=2)
