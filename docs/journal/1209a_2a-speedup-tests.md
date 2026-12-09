# 2a speedup: changes and tests (Dec 9, 2026)

Branch `feat/ta-speedup`, on top of `MPTradingActivity` at `ecac9e0`.

## What changed in `2a_CompustatToLongshort.R`

- Signals run in chunks of 50 on the worker cluster. Each chunk is saved to
  `../Data/tmp2a_chunks/` and all chunks are combined once at the end. Before,
  `e5947f0`'s custom `combine_ls` merged results one signal at a time in the
  main process, which grows with the square of the number of signals (timed on
  synthetic results: 15 s at 1,000 signals, 53 s at 2,000; roughly 3 hours
  extrapolated to 29,315).
- Each worker reads the shared columns of `tmpAllDat.fst` once; a signal reads
  only its own one or two accounting variables.
- Stocks are ranked once per signal (`assign_extreme_legs`), and the legs feed
  the ew and vw long-short returns and the trading activity (`aggregate_legs`).
- Signals are built with a 12-row lag in data.table instead of dplyr's
  arrange, group_by and lag. Same arithmetic.
- Chunk files are never deleted (see Dropbox below). Each records a hash of
  the run's settings and of `tmpAllDat.fst`'s modification time; a chunk from
  another run, or one left unreadable by a crash mid-write, is recomputed and
  overwritten in place.

## Notes for running it

- `../Data/tmp2a_chunks/` (~1 GB for a full run) stays on disk after a run and
  is overwritten by the next one. If a run stops partway, rerun with
  `prep_data = FALSE` to resume from the chunks already saved.
- The outputs match `e5947f0`'s (tests below), so existing `LongShort.RData`
  and `TradingActivity.RDS` files do not need to be rebuilt.

## Tests

Run on a 24-core / 62 GB machine. The comparison runs used an evenly spaced
subset of 400 signals at `num_cores = 4`, sharing one `tmpAllDat.fst`, with
outputs compared to a run of `e5947f0`'s 2a on the same subset.

| Test                                                             | Result                                                                                                    |
| ---------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| New 2a vs `e5947f0`, 400 signals                                 | `TradingActivity` identical; returns equal up to 1.4e-13 (summation order); same rows, order, and columns |
| Signal builder vs the dplyr code, all six signal forms           | Identical, on a fixture with short histories, missing values, and zero denominators                       |
| Kill after 4 of 8 chunks, then resume (before no-delete)         | Resumed the 4 missing chunks; output identical to an uninterrupted run                                    |
| Rerun with unchanged settings                                    | Reused all 8 chunks; output identical                                                                     |
| Changed settings (300 signals), then back to 400                 | Recomputed all chunks of the new run; back at 400, recomputed 6 and reused 2; identical to the fresh run  |
| Truncated, foreign-run, and missing chunk files                  | All treated as missing and recomputed                                                                     |
| Full run, 29,315 signals, `num_cores = 10` (before no-delete)    | 29.5 min, peak ~37 GB, no failed chunks; outputs feed 3a, 3f, S3c, S3d                                    |
| Earlier S3c tables (Dec 7 run): broad benchmark, Categories rule | All 40 coefficients same sign, each within 0.3 of those tables' SE; mined side within 0.16 SE             |

Speed on 400 signals at 4 workers: signal loop 3.2 min (`e5947f0`), 2.3 min
with chunking, 57 s with the data.table signal builder. Peak memory was about
the same (9.7 vs 8.6 GB). Worker memory at 4 workers: 1.7-2.0 GB each in 2a,
2.2-5.3 GB (PSS) in 3a's forked workers.

The test scripts were temporary and have been deleted.

## Dropbox

Deleting `tmp2a_chunks/` seconds after Dropbox finished uploading it left the
files on Dropbox's server, which restored the folder as a broken online-only
placeholder: every name in it failed with "Resource deadlock avoided" until the
folder was deleted on the server. Deletes in general sync fine; the problem is
deleting files right after they are saved. Hence 2a no longer deletes its
chunk files.
