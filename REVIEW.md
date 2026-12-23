# Review guide

## 60 minutes: the five files to understand

| Min | File | What to take away |
|---|---|---|
| 15 | `RULES.md` | what every number means: sections 0, 2, 4, 5 and 6 word for word, the rest quickly |
| 15 | `src/outage_ledger/notices.py` | from a raw record to a claim: `classify`, `publications`, `claim_segments` |
| 12 | `src/outage_ledger/gold.py` | `declared_availability`, the rectangles. The hardest function; draw two overlapping notices on paper |
| 8 | `src/outage_ledger/asof.py` | `AsOf` against `Hindsight`. Look for anything that could leak later data |
| 10 | `src/outage_ledger/tables.py` | `sync`, the only way rows change |

With more time, three more: `src/outage_ledger/pipeline.py` (which notices, units and days one load may touch), `tests/test_bitemporal.py` (does "delete the future" really prove rule 1?) and `tests/test_oracle.py` (the comparison with the independent version in `oracle/`).

## Ten interview questions

Answer each one aloud, then check yourself in the file.

1. What is the difference between event time and known time, and which source field is each one built from? → `RULES.md`, sections 0 and 4
2. A notice is dismissed at 15:00. What does a query for 14:59 return, what does one for 15:00 return, and why? → `RULES.md`, section 5
3. Two notices for one unit overlap. Which MW value counts, and where is that decided in the code? → `src/outage_ledger/gold.py`, `declared_availability`
4. The same notice arrives in two files. Which copy is accepted, and why does load order not matter? → `src/outage_ledger/notices.py`, `classify`
5. Revision 5 is published after revision 6. What does the market see, and how does the table show it? → `src/outage_ledger/notices.py`, `publications`
6. Why does an as-of answer never contain `known_to`? → `src/outage_ledger/asof.py`, `AsOf.declared`
7. When may a metered value appear in an as-of answer, and what does the answer say if it may not? → `src/outage_ledger/asof.py`, `AsOf.output` and `Hindsight.why_no_output`
8. How can a second load of the same files commit nothing at all? → `src/outage_ledger/tables.py`, `_sync` and `_stage_differences`
9. One late revision arrives for one day. Which notices, units and tables are recomputed? → `src/outage_ledger/pipeline.py`, `_refresh_notices`
10. How are 46- and 50-period days handled without a list of clock-change dates? → `src/outage_ledger/settlement.py`, `periods_in_day`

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
