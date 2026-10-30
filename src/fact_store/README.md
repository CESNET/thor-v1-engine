# Thor Fact Store

## Requirements

- Python 3.12+ 
- Nothing else Dragonfly is not part of the solution yet.

## Running the tests

Full suite (25 tests):

```bash
python -m unittest
python -m unittest -v
```

By file:

```bash
python -m unittest test_store -v          # 20 unit tests
python -m unittest test_integration -v    # 5 integration scenarios
```


### Expected log noise

The suite deliberately exercises logging, so a green run is noisy. All of the
following are expected and indicate the corresponding test passed:

- `INFO` `Evicting stale domain: ...` — TTL eviction
- `WARNING` `Duplicate fact dropped (contract violation): ...` — immutability guard
- `WARNING` `Evict refused: domain ... is 'running' ...` — eviction refuses non-terminal domains
- `ERROR` `Error in StaleDomainEvictor: simulated store failure` (with traceback) — evictor resilience test



### Optional: Poetry virtualenv

```bash
poetry install --no-root
poetry run python -m unittest
```
