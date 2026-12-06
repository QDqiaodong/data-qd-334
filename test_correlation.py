import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from correlation import Correlator, Pair
from demo import exercise


class CorrelationTests(unittest.TestCase):
    def test_waits_for_full_horizon_and_persists_final_decisions(self):
        with TemporaryDirectory() as temp:
            self.assertEqual(exercise(Path(temp) / 'events.db'), (Pair('lost', None), Pair('request', 'earlier')))

    def test_later_event_wins_when_it_is_really_closer(self):
        with TemporaryDirectory() as temp:
            correlator = Correlator(Path(temp) / 'events.db', 4)
            correlator.add_left('observe', 8)
            correlator.add_right('far', 5)
            correlator.advance_right(8)
            correlator.add_right('near', 9)
            self.assertEqual(correlator.advance_right(12), (Pair('observe', 'near'),))
            with self.assertRaisesRegex(ValueError, 'backward'):
                correlator.advance_right(11)
