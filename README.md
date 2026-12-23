# outage-ledger

For any British power plant outage: what did the market know at time T, how did the notice change later, and what did the unit actually generate?

A reproducible bitemporal data platform on public Elexon data (REMIT outage notices with all revisions, metered output per unit). It is not a forecast model.

![Every revision of one outage: outage time across, publish time down](docs/replay.png)

## Why I built this

_To be written by the author._

## Try it

Needs Docker with about 6 GB of memory. No account, no key. For one month instead of twelve, first create a file `.env` with the line `LEDGER_FIRST_DAY=2026-10-01`.

```sh
docker compose build
docker compose run --rm app outage-ledger fetch all
docker compose run --rm app outage-ledger load all
docker compose run --rm app outage-ledger asof --unit T_ROCK-1 --known 2026-10-18T22:00Z
```

`fetch` stores raw responses and never asks twice. Add `--hindsight` to `asof` to see what came later. Open `docs/replay.html` for one outage, revision by revision. `docker compose --profile ui up dagster` starts Dagster on port 3000.

## What it guarantees

[RULES.md](RULES.md) is the specification; the tests hold the code to it:

- "As of T" never uses anything published after T. The test deletes the future and compares.
- Loading twice, or in another order, gives the same tables. A repeated load commits nothing.
- A one-day backfill changes only what that day affects.
- 46- and 50-period days are right; everything is UTC.
- Every file adds up: received = accepted + quarantined + duplicates.
- `oracle/`, a plain-Python version written from the rules alone, gives the same results.

[MODEL.md](MODEL.md) describes the tables, [REVIEW.md](REVIEW.md) the order to read the code in.

## Size

Twelve months: 75 MB of compressed raw files, 5 million records, 304 units, 8 to 14 minutes to load. It fits easily in DuckDB, which reads all the raw files in half a minute. Spark and Delta were chosen for learning.

## Limitations

- A mismatch between notice and output is only a mismatch. It says nothing about cause or intent.
- Elexon serves only the latest settlement run, so when a first output value became public is mostly unknown. As-of answers say so.
- The source has holes: missing revisions, and no messages at all on 25–26 April 2026.
- If a participant corrects the unit name under the same notice id, the old claim is never ended.
- The unit list is today's; it has no history.
- Only units with production outage notices are covered.
- The data licence must be read before publishing any data or the replay page.

## AI assistance

Claude (Anthropic) wrote the code, tests and documents from my brief; I review them. The Spark code and the independent version came from separate agents, and the second never saw the first one's code. Both are the same model family, so they may share a blind spot.

Code: MIT. Data: © Elexon Limited, under its own terms.
