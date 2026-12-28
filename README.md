# outage-ledger

For any British power plant outage: what did the market know at time T, how did the notice change later, and what did the unit actually generate?

A bitemporal data platform on public Elexon data: outage notices (REMIT) with all revisions, and metered output per unit. Not a forecast model.

![Every revision of one outage: outage time across, publish time down](docs/replay.png)

## Why I built this

I was not interested in energy as such; I was looking for public data where the past changes afterwards. Companies often revise their outage notices, so what could be known at a given moment is a real question. I wanted to practise Spark, Delta and Dagster on a real task, and to learn how to prove that no later information leaks in. It is for data engineering teams who want to see how I check my work.

## Try it

Needs Docker with about 6 GB of memory. No account, no key. For one month only, first put `LEDGER_FIRST_DAY=2026-10-01` in `.env`.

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
- `oracle/`, a plain-Python version, gives the same results wherever they were compared.

More: [tables](MODEL.md), [reading guide](REVIEW.md).

## Size

Twelve months: 75 MB compressed, 5 million records, 304 units, 8 to 14 minutes to load. This would fit easily in DuckDB, which reads all of it in half a minute. Spark and Delta were chosen for learning.

## Limitations

- A mismatch between notice and output is only a mismatch. It says nothing about cause or intent.
- Elexon serves only the latest settlement run, so the first publish time of output is mostly unknown. As-of answers say so.
- The source has holes: missing revisions, and no messages at all on 25–26 April 2026.
- If a participant corrects the unit name under the same notice id, the old claim is never ended.
- The unit list is today's, without history.
- Only units with production outage notices are covered.
- A day downloaded before it ended stays incomplete until `fetch notices --refresh`.
- After a killed one-day load, load that day again: loading the next day hides the gap.
- The plain-Python version was written separately, without seeing the Spark code, but both could share the same misreading of the rules.

## Data and licence

Contains BMRS data © Elexon Limited copyright and database right 2026 ([licence](https://www.elexon.co.uk/data/balancing-mechanism-reporting-agent/copyright-licence-bmrs-data/)). This project is not affiliated with Elexon.

The code is under the [MIT licence](LICENSE).
