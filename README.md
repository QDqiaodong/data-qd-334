# Watermark-gated temporal correlation

`Correlator` stores left observations and independently arriving right events at integer ticks. Advancing the right-side watermark declares all right ticks up to and including that point closed. A left observation becomes final once the watermark reaches its tick plus the match radius. The closest eligible right event wins, with earlier ticks then IDs breaking ties. An unmatched observation receives an explicit final result.

Right events at sealed ticks and backwards watermarks fail. A late left observation can be evaluated by calling `advance_right` again, including at the same tick. Source records and final results are retained, and a right event may match multiple left events. All producers use the same tick domain.

## Run locally

Python 3.9+ with the standard library. The demo uses synthetic event times in SQLite and reopens between arrivals.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
before_watermark=pending tie=earliest after_reopen=retained late=rejected unmatched=final
```
