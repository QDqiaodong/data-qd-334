# Watermark-gated temporal correlation

`Correlator` stores left observations and independently arriving right events at integer ticks. Advancing the right-side watermark declares all right ticks up to and including that point closed. A left observation becomes final once the watermark reaches its tick plus the match radius. The closest eligible right event wins, with earlier ticks then IDs breaking ties. An unmatched observation receives an explicit final result.

Right events at sealed ticks and backwards watermarks fail. A late left observation can be evaluated by calling `advance_right` again, including at the same tick. Source records and final results are retained, and a right event may match multiple left events. All producers use the same tick domain.

## Exclusive correlation with an archive

`RightArchive(path, capacity)` stores the original right-event bodies in source
order. `append(event, tick, body)` returns `(seq, event, tick)` with sequence
numbers starting at 1 that are never reused after reclamation; bodies are
1–4096 bytes and retention holds 1–32 records (a full archive raises
`OverflowError` without consuming a sequence). `records()` lists the still
readable `(seq, event, tick, body)` tuples. `reclaim(join, through)` physically
removes the prefix up to `through` and reports how many rows were deleted,
refusing (and deleting nothing) when `through` exceeds the bound returned by the
bound correlator's `reclaimable()`.

`ExclusiveCorrelator(path, radius)` pairs with exactly one archive in the same
database file and only ingests the `(seq, event, tick)` headers returned by
`append`. Left observations arrive via `add_left(event, tick)` and right headers
via `add_right(header)`; `advance(left, right)` closes the two watermarks
(initial value -1). Events on sealed ticks, backwards watermarks, sequence gaps,
duplicate per-side IDs and invalid inputs all raise `ValueError` with no partial
write, and each side accepts at most 32 events between advances.

Candidate edges join a left and right event whose tick difference is at most the
radius, with every event used at most once. A connected component is finalized
only once no future event on either side can join it. At that moment the
objective is lexicographic: maximize the number of pairs, then minimize the
total absolute tick difference. A left `Pair` (or `Pair(event, None)` when it is
forced unmatched) is published only when every optimum allocation consistent
with the manual `confirm(left_id, right_id)` calls agrees on it. Confirmations
must hold simultaneously and preserve the first-sealed optimum; incompatible or
unsealed requests raise `ValueError`, while repeating a confirmation is a
no-op. `advance` and `confirm` return the newly published `Pair` tuples and
`results()` lists every published result sorted by left ID. Published results
are immutable and survive reopening both classes.

`reclaimable()` reports the longest continuous source prefix that may be
removed: it cannot pass an un-ingested header, a right event inside an unsealed
component, or a sealed-component right that can still match a left without a
public result in some optimum allocation.

## Uncertain cross-clock joins and calibration

`ClockJoin(left, right, radius, anchors)` performs one batch-level join when the
right clock is related to the left clock by an unknown rational affine map
`G(t) = a*t + b` with `1/2 <= a <= 2`. Each side has at most 32 unique
`(id, tick)` events; ticks and the radius use the same nonnegative int64 rules
as the legacy correlator. Anchors are 1–8 `(t, lo, hi)` constraints
`lo <= G(t) <= hi`; invalid input or an infeasible constraint set raises
`ValueError`.

For every feasible clock, each left independently chooses the eligible right
with minimum exact rational deviation. Equidistant choices use the earlier
right tick and then the smaller right ID. A `Pair` is published only when that
choice (including explicit `Pair(id, None)`) is the same for every feasible
clock; otherwise the left remains pending. `results()` returns published
pairs sorted by left ID. All arithmetic is exact (`fractions.Fraction` via an
integer Fourier–Motzkin feasibility check), including closed radius and anchor
boundaries and ticks shifted by `2**53`.

`ClockJoin.calibrate(options, measure)` selects one of 1–8 distinct
`(t, h)` probes. For each probe it compares the number of additional pairs
published under each currently feasible answer to `G(t) < h`, maximizes the
worst-case count, and breaks ties by lexicographically smallest `(t, h)`. It
then calls `measure(t, h)` exactly once, applies the Boolean answer as a strict
or closed constraint, and returns `((t, h), newly_published_pairs)`. An
instance accepts at most eight answers; callback exceptions propagate
unchanged, while non-Boolean or contradictory answers raise `ValueError` and
leave the previous constraints and results intact.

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
