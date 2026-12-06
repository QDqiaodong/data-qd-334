from pathlib import Path
from tempfile import TemporaryDirectory

from correlation import Correlator, Pair


def exercise(path):
    correlation = Correlator(path, 3)
    correlation.add_left('request', 10)
    correlation.add_left('lost', 20)
    correlation.add_right('earlier', 8)
    assert correlation.advance_right(11) == ()
    correlation = Correlator(path, 3)
    correlation.add_right('closer', 12)
    assert correlation.advance_right(13) == (Pair('request', 'earlier'),)
    try:
        correlation.add_right('too-late', 10)
    except ValueError:
        pass
    else:
        raise AssertionError('sealed time accepted a delayed event')
    assert correlation.advance_right(23) == (Pair('lost', None),)
    assert correlation.advance_right(23) == ()
    return correlation.results()


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        assert exercise(Path(temp) / 'events.db') == (Pair('lost', None), Pair('request', 'earlier'))
        print('before_watermark=pending tie=earliest after_reopen=retained late=rejected unmatched=final')
