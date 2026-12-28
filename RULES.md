# Rules

This is the specification. `src/` (Spark) and `oracle/` (plain Python) both implement it, separately.
If code and this file disagree, one of them is a bug.

## 0. Words

- **Notice**: one REMIT `mrid` *for one unit name*. The unit name is `assetId`, or `affectedUnit` if `assetId` is missing or blank, or empty. The `mrid` alone is not enough: some ids are reused for many units at once (one covers 22 units of 18 companies). The price: if a participant corrects the unit name under the same `mrid`, the claim for the old name is never ended. The data does not say which case is which.
- **Publication**: one published version of a notice.
- **Event time**: when the unit is said to be unavailable. **Known time**: when the market could read it (`publishTime`).
- All instants are UTC. All intervals are half-open: `[from, to)`.

## 1. Raw files

Every API response is stored once, unchanged, gzipped, next to a sidecar with the same name and `.meta.json`:

`data/raw/<dataset>/<request_key>/<fetched_at>.json.gz`

| dataset | one file holds | records are in |
|---|---|---|
| `remit_day` | notices published on one UTC day (`request_key` = `YYYY-MM-DD`) | the top-level array |
| `remit_history` | notices published before the window, fetched by id | the `data` array |
| `b1610_day` | metered output, one settlement date, up to 150 units | the top-level array |
| `bm_units` | BM unit reference list | the top-level array |
| `remit_by_event`, `remit_by_publish` | id lists, used only to plan `remit_history` | not loaded; `raw_response` keeps the event range asked for in `remit_by_event` |

The sidecar holds `dataset`, `request_key`, `url`, `params`, `fetched_at`, `sha256` (of the uncompressed body), `record_count`.
A record's address is (`source_file`, `source_row`): the path below `data/raw` with `/`, and the 0-based position in the array.
Request windows include both ends, so a message published exactly at midnight is in two files.
`remit_history` holds what was published before the first `remit_day` on disk, for notices about events from that day to the last notice day of the window.

## 2. Accounting

Every record gets exactly one disposition: `accepted`, `quarantined` or `duplicate`.
For every file: `record_count` in the sidecar = accepted + quarantined + duplicates.

1. Check the record (sections 3 and 7). If any check fails it is **quarantined** with every reason that applies.
2. Among good records with identical content, the one with the smallest (`source_file`, `source_row`) is **accepted** and the others are **duplicates**. Files are compared across the whole dataset family (`remit_day` + `remit_history`, or `b1610_day`).

"Identical content" means every field below is equal after parsing. A missing field equals null, an empty list does not. Spaces around `mrid`, `assetId` and `affectedUnit` are removed first, everywhere. The API's `id` field is ignored.
REMIT: `mrid, revisionNumber, publishTime, createdTime, messageType, messageHeading, eventType, unavailabilityType, participantId, registrationCode, assetId, assetType, affectedUnit, affectedUnitEIC, affectedArea, biddingZone, fuelType, normalCapacity, availableCapacity, unavailableCapacity, eventStatus, eventStartTime, eventEndTime, durationUncertainty, cause, relatedInformation, outageProfile`.
B1610: `bmUnit, settlementDate, settlementPeriod, settlementRunType, publishTime, quantity`.

The same `mrid` and `revisionNumber` published at two different times are **two publications**, not duplicates.

## 3. REMIT checks (quarantine reasons)

Seconds are optional in times. `9.0` is a whole number.

| reason | when |
|---|---|
| `not_an_object` | the record is not a JSON object (no other reason is then given) |
| `missing_mrid` | `mrid` missing or blank |
| `bad_revision_number` | `revisionNumber` is not a whole number of at least 1. A numeric string such as `"9"` is fine |
| `bad_publish_time` | `publishTime` missing or not ISO-8601 with `Z` |
| `publish_time_outside_request` | `remit_day` only: a good `publishTime` outside `[day 00:00, next day 00:00]`, both ends included |
| `unknown_event_status` | `eventStatus` is not `Active`, `Inactive` or `Dismissed` |

These apply only when `messageType` is `UnavailabilitiesOfElectricityFacilities`:

| reason | when |
|---|---|
| `bad_event_time` | `eventStartTime` or `eventEndTime` missing or not ISO-8601 with `Z` |
| `event_end_before_start` | both are good and end < start |
| `bad_capacity` | `availableCapacity` missing or not a JSON number (a numeric string is not a number here) |
| `bad_outage_profile` | the profile is not a list, or a segment has a missing or bad time or capacity, or ends before it starts |

`createdTime` is never used to decide what was known: in summer it is often one hour after `publishTime`.

## 4. Order of publications

Within a notice, publications are ordered by `publishTime`, then `revisionNumber`, then `createdTime` (null first), then (`source_file`, `source_row`). The last two only break ties inside one second.
`publication_seq` counts 1, 2, 3 in that order.

- `known_from` = `publishTime`. `known_to` = `publishTime` of the next publication, or null if there is none.
- A publication is **in force at T** when `known_from <= T` and (`known_to` is null or `T < known_to`).
- If two share a `publishTime`, the earlier one in the order was never in force.
- A quarantined record is not a publication: it ends nothing.
- Publish order wins over revision numbers. If revision 5 is published after revision 6, revision 5 is in force from then on; the row is flagged `revision_out_of_order` (its number is lower than an earlier publication's of the same notice).

## 5. From a publication to a claim

**Unit.** First match wins: (1) `assetId` is an `elexonBmUnit`; (2) `affectedUnit` is a `nationalGridBmUnit`; (3) `affectedUnit` is an `elexonBmUnit`; (4) `assetId` is a `nationalGridBmUnit`. The result is always the `elexonBmUnit`. If (2) or (4) finds more than one `elexonBmUnit`, the unit is null (`ambiguous`). That stops the search. No match: null (`unmapped`). Reference rows without an `elexonBmUnit` are ignored.

**Use.** Every accepted publication gets one `claim_use`, first match wins:
`not_unavailability` (other message type) · `not_production` (`eventType` is not `Production unavailability`) · `no_unit` · `dismissed` · `negative_available` (`availableCapacity`, or a segment with start < end, is below 0) · `zero_length_event` (start = end) · `declares`.
Only `declares` makes a claim. The others stay in the tables with their label. Any later publication of the notice ends the earlier claim, whatever its own label is.

**Dismissed.** A dismissal ends the notice's claim from its own `publishTime`. It never changes what was known before. It does not mean the outage did not happen: many are dismissed after the declared end.
**Inactive** notices still make a claim; the event window is what the participant last said.

**MW.** Without a profile, `availableCapacity` holds for the whole event. With an `outageProfile`:
segments with start = end are ignored (and counted); segments are cut to the event window; where segments of one publication overlap the lowest `capacity` holds; parts of the event no segment covers use `availableCapacity`. Segment `capacity` is available MW, not lost MW.

## 6. As of T

For a unit, an event instant E and a known time T: take every claim of the unit whose publication is in force at T and whose event interval contains E.

- **Declared available MW** = the lowest MW among them. All contributing notices are listed. With no claim there is no declaration (not zero, not full capacity).
- The answer must be the same if everything published after T had never been downloaded. So it never shows `known_to`, later revisions or gaps.
- T must be inside the loaded period: from the first loaded `remit_day` to the end of the last day of the unbroken run of loaded days. Otherwise the query refuses.
- The answer names the time of the newest message of any notice at or before T. If that is more than 6 hours before T it warns: the source was silent, or has a hole. (On 25 and 26 April 2026 it holds nothing at all.)
- Notices from before the first loaded day were fetched only for a range of events. If the question goes past that range, or the range begins before the first loaded day (then the days in between are missing), the answer warns that an earlier notice may be missing. The warning looks at the range asked for, never at what came back, so it says nothing that was published after T.
- The unit must be an `elexonBmUnit` of the reference list. Otherwise the query stops and suggests the ids with that name or grid name, ignoring case. A known unit without a claim is not an error.
- The replay page's main sentence is this answer for E = T, or for the next declared step if nothing holds at T. Neighbouring steps with the same MW are one. If the step reaches the end of the page's period it says "at least".
- The BM unit reference list is today's list. It has no history, so it is the one input that is not as of T.

**Hindsight** is a separate, clearly labelled answer that may use later data:

- `source_gap`: revision n of an `mrid` is missing for every unit while higher ones exist. If a is the highest seen revision below n and b the lowest seen above n, knowledge is uncertain from the earliest `publishTime` of a (null if there is no a) to the latest `publishTime` of b. Gap kind is `leading` if there is no a, otherwise `internal`.
- For output not provable at T: `not_yet_published` (T is before the half-hour's end, or the held run is `II` and was published after T); `later_run_only` (the held run is later than `II` and was published after T: an earlier run may have been public, the API no longer serves it); `publish_time_unknown` (no publish time in the source); `no_record` (the half-hour has ended and the source holds no value at all). `not_yet_published` is checked first, then `no_record`.

## 7. Metered output (B1610)

**Settlement time.** Settlement dates are Europe/London calendar days. Period 1 starts at local midnight; period p starts (p - 1) x 30 minutes later in elapsed time. A day has 46, 48 or 50 periods. Average MW = MWh x 2.
`halfHourEndTime` has no zone marker; it is read as UTC and must equal the computed end.

| reason | when |
|---|---|
| `not_an_object` | as above |
| `missing_bm_unit` | `bmUnit` missing or blank |
| `bad_settlement_date` | missing or not `YYYY-MM-DD` |
| `settlement_date_outside_request` | a good date that is not the requested one (sidecar `params.settlementDateFrom`) |
| `bad_settlement_period` | not a whole JSON number |
| `period_out_of_range` | good date and period, but period < 1 or above that day's count |
| `half_hour_end_mismatch` | period in range, but `halfHourEndTime` is missing or not the computed end |
| `unknown_run_type` | not one of `II, SF, R1, R2, R3, RF, DF` |
| `bad_publish_time` | present but not ISO-8601 with `Z` (null is allowed) |
| `bad_quantity` | missing or not a JSON number |
| `conflicting_quantity` | otherwise good records with the same unit, date, period, run and publish time but different quantities: all of them |

**Best value.** Runs rank `II < SF < R1 < R2 < R3 < RF < DF`. The best value of a half-hour has the highest run, then the latest `publishTime` (null first), then the largest (`source_file`, `source_row`).
**As of T** only rows with a known `publishTime <= T` count; best value among those. A null publish time is never provable.

## 8. Notice against output

One row per unit and half-hour where a declaration exists in at least one of these views:
`day_ahead` (T = start - 24 h), `at_start` (T = start), `latest` (end of the loaded period).
Views are computed for every half-hour of the output window, also where T lies just before the loaded period.
In each view declared MW is the time-weighted mean over the covered seconds of the half-hour, with `covered_seconds` kept.

`comparison` uses `at_start` and the best value, first match wins:
`no_output` (no metered value) · `not_declared_at_start` · `partly_covered` (`covered_seconds` < 1800) · `above_declared` (average MW > declared + tolerance) · `within_declared`.
Tolerance = the larger of 1 MW and 1% of the highest `normalCapacity` among the notices behind `at_start` during the half-hour (missing values ignored). It is null when `at_start` is.
A difference smaller than 0.000001 MW counts as equal.

`above_declared` is a difference between two public numbers. It says nothing about why, and nothing about anyone's intent. Output below the declared level is normal: available is not the same as running.
