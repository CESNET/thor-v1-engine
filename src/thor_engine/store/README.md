# Thor Fact Store

Redis-compatible store for the facts of each domain: one JSON document per
domain under `thor:domain:{dn}`. Dragonfly is the only backend; the engine is
the sole writer.

## Requirements

- Docker
- [uv](https://docs.astral.sh/uv/); `uv sync` from the repo root installs Python and the dependencies

## Start the store

From the repository root:

```bash
docker compose up -d --wait dragonfly
```

- Image pinned to `docker.dragonflydb.io/dragonflydb/dragonfly:v2.1.0`, port
  6379, healthcheck via the in-image `redis-cli`, `restart: unless-stopped`.
- `--dbfilename=` (empty) disables snapshot files the store is **not persistent**.
  `*.dfs` / `*.rdb` are gitignored as a safety net.

Stop / tail logs / status:

```bash
docker compose down
docker compose logs -f
docker compose ps
```

### Persistence is intentionally off

With snapshots disabled, Dragonfly lives purely in RAM and any restart —
`docker compose restart`, `down`/`up`, or a host reboot — starts from a clean
store. If in-flight domains ever need to survive restarts, mount a volume and
give Dragonfly a `--dbfilename` plus `--snapshot_cron`.

## Running the tests

The store tests run against the live Dragonfly on a dedicated test database,
`redis://localhost:6379/1` (override with `THOR_TEST_STORE_URL`), flushed
before every test, so they never touch data on DB 0. Without a reachable
Dragonfly they are skipped. From the repository root:

```bash
uv run python -m unittest discover -s tests -v                        # whole suite
uv run python -m unittest discover -s tests -p 'test_store*.py' -v    # store only
```

### Expected log noise

The suite deliberately exercises logging, so a green run is noisy. All of the
following are expected and indicate the corresponding test passed:

- `INFO` `Evicting stale domain: ...` — TTL eviction
- `WARNING` `Duplicate fact dropped: ...` — immutability guard
- `WARNING` `Evict refused: domain ... is 'running' ...` — eviction refuses non-terminal domains
- `ERROR` `Error in StaleDomainEvictor: simulated store failure`  — evictor resilience test
