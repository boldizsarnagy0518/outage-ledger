# Review guide

## Eight files, in this order

1. `RULES.md`: what the numbers mean. Everything else follows from it.
2. `src/outage_ledger/notices.py`: checks, order of publications, from notice to claim.
3. `src/outage_ledger/gold.py`: `declared_availability`, the rectangles. The hardest function.
4. `src/outage_ledger/asof.py`: `AsOf` against `Hindsight`. Look for anything that could leak later data.
5. `src/outage_ledger/tables.py`: `sync`, the only way rows change.
6. `src/outage_ledger/pipeline.py`: which notices, units and days one load may touch.
7. `tests/test_bitemporal.py`: does "delete the future" really prove rule 1?
8. `tests/test_oracle.py`: the comparison with the independent version in `oracle/`.

## Five hardest decisions

**1. A notice is `mrid` + unit name, not `mrid` alone.**
80 of about 19,500 ids are used for several units, 73 of them at the same time. With `mrid` alone, a message for one unit would end the claim of another.
*Alternatives:* `mrid` alone (simple, wrong in those cases); `mrid` + participant (one participant also reuses an id across its own units).
*Price:* a corrected unit name leaves the old claim standing.

**2. Publish time decides the order, not the revision number.**
A reader at T saw the message published last. In 378 publications the revision number is lower than one before it.
*Alternatives:* highest revision wins (what the API's own list shows; it rewrites the past); quarantine falling numbers (hides what readers really saw).

**3. As-of answers are stored as rectangles, not computed per question.**
One table, one filter, easy to check by eye, and the replay page draws it directly.
*Alternatives:* keep only claims and resolve overlaps in each query (less storage, but every reader repeats the logic); a snapshot per day (simple, but wrong between snapshots).
*Price:* one late notice means recomputing all rectangles of its unit.

**4. `sync` compares first and merges only differences.**
This gives "same load, no commit" and keeps a backfill in its lane, and both can be tested through table versions.
*Alternatives:* overwrite a partition (fast, but a late revision changes notices from other days); plain `MERGE` (never deletes, so a corrected file leaves old rows behind).
*Price:* every load reads the slice it might change.

**5. Metered output without proof of its publish time counts as unknown.**
The API serves only the latest settlement run, so for most half-hours nobody can show when a first value appeared.
*Alternatives:* assume the usual settlement calendar (more answers, but guesses that look like facts); ignore the question and join output freely (leaks later data into the past).
*Price:* most as-of answers about output are "not provable".

## Three small changes to make yourself

Each needs a few lines and one test. None is implemented.

1. **Lead time.** Add `lead_minutes` to `notice_change`: event start minus publish time, negative when the outage had already begun. Start in `notices.changes`, add the rule to `RULES.md`, and check three values by hand with the `MOVING` notice in `tests/scenario.py`.
2. **See the rejects.** Add `outage-ledger quarantine [--reason X]`, which prints reason, source file and row number. `_audit` in `cli.py` shows the pattern; `tests/scenario.py` already holds one bad record per reason.
3. **A choice for the silence warning.** `SILENCE` in `answer.py` is fixed at 6 hours. Make it an `asof --silence-hours` option. `RULES.md` says "more than 6 hours", so test both sides of the exact limit.
