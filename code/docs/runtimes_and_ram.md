# Script runtimes and memory

How long each script in the `MAIN.R` chain takes and how much RAM it needs, so
you can tell a slow stage from a hung one and size parallel work safely.

The measured baseline below comes from a full end-to-end run of Chapters 2-9 on a
24-core / 62 GB machine with **effectively no swap**, using
`globalSettings$compute$num_cores = 4` and
`globalSettings$universe$dataVersion = 'CZ-style-v8b'`. Total wall
time is **~6h 14m**. Runtimes come from output-file mtimes and a stage monitor;
treat sub-minute figures as approximate. Chapter 1 re-pulls external data and is
run only when refreshing the vintage, so it is not part of these figures. Later
pipeline refactors moved a few minutes of work between stages; no newer full-run
total has been measured.

## Current pipeline

`MAIN.R` starts every stage as a separate `Rscript` process. Chapters 2-3 and
Sections S2-SA also start every child script as a separate process.
Consequently, memory is returned to the operating system at both stage and
child-script boundaries.

## Runtimes

Measured at `num_cores = 4`.

| Current script                |             Runtime | Notes                                                                                                                                                                                                                                                                                          |
| ----------------------------- | ------------------: | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `0_Environment.R`             |             < 1 min | Definitions only; sourced separately by many scripts.                                                                                                                                                                                                                                          |
| `1_Download_and_Clean.R`      |        not measured | Network-dependent; run only to refresh the data vintage.                                                                                                                                                                                                                                       |
| **`2_DataMining.R`**          | needs remeasurement | Now owns only construction of the two mined universes; the prior total included matching and factor adjustment.                                                                                                                                                                                |
| ↳ `2a_CompustatToLongshort.R` |         **~4h 05m** | See the phase breakdown below. Includes deriving valid-denominator metadata in memory (~2 min; formerly the standalone `1a_ValidDenoms.R`).                                                                                                                                                    |
| ↳ `2c_TickerToLongshort.R`    |            ~1-2 min | Writes `ticker_Harvey2017JF.RDS`.                                                                                                                                                                                                                                                              |
| **`3_Precompute.R`**          |         **~1h 35m** | Raw benchmark prep, DM summaries, factor adjustment, and the two correlation/PCA cache scripts. Measured September 2026 from output-file mtimes; `3e` was timed in a separate run after the others.                                                                                            |
| ↳ `3a_PrepDMBenchmarks.R`     |         ~9 min 20 s | Four-worker measurement; owns raw accounting/ticker variants, the matched event-time panel, and compact matched-uncorrelated pairs.                                                                                                                                                            |
| ↳ `3b_DataMiningSummary.R`    |             ~24 min |                                                                                                                                                                                                                                                                                                |
| ↳ `3c_FactorAdjustedDMPrep.R` |              ~2 min | Fits sample-specific CAPM/FF4 across 127 windows and writes the sample-specific factor-adjusted benchmark results.                                                                                                                                                                             |
| ↳ `3d_DMCorrelationsPCA.R`    |             ~16 min | Pairwise correlations and the PCA table behind Table 1 panel (b).                                                                                                                                                                                                                              |
| ↳ `3e_DMSpanPCA.R`            |             ~43 min | Spanning analysis for the appendix plots; the heaviest step for memory (see below). Runs last in Chapter 3.                                                                                                                                                                                    |
| Time-FE robustness appendix   |              ~3 min | Measured with its pinned inputs and caches already present. External-data pipeline, excluded from the historical baseline. Its raw CZ archive is about 2.3 GB and its Arrow signal-panel cache about 2.5 GB; acquisition and an absent detailed CRSP cache can require WRDS.                   |
| **Sections S2-S4**            |          **~2 min** | Main-text exhibit stages; each child is a fresh R process reading upstream caches. Section 3 estimates the main MP-style decay models in `S3a_MPStyleDecayModels.R` (writes `mp_style_decay_models.RDS`, ~31 MB), then `S3b_MPStyleDecayTables.R` renders them. `SA_Appendices.R` adds ~2 min. |
| **`9_ExportDataToCsv.R`**     |              ~1 min | Reads chapter-2 caches; writes `../Data/Export`.                                                                                                                                                                                                                                               |

### Inside `2a_CompustatToLongshort.R`

Signals run in chunks of 50 on a PSOCK cluster; each chunk's long-short returns
and trading activity are saved to `../Data/tmp2a_chunks/` and combined once at
the end, then saved (compressed `saveRDS`, single-threaded). Measured December
2026 after the rewrite of the signal loop (chunked jobs and a data.table signal
builder), with `num_cores = 10` on a 24-core / 62 GB machine: 29.5 min in total
for 29,315 signals (data prep ~1.5 min, signal loop ~27 min, combine and save
~2 min), peaking at ~37 GB for the whole process tree. The table below is the
code before the rewrite.

| Phase (before the rewrite)                         |                                                     Runtime (`num_cores = 4`) |
| -------------------------------------------------- | ----------------------------------------------------------------------------: |
| `foreach` dispatch over 29,315 signals (4 workers) | ~214 min. Per-1,000 pace starts ~10 min and improves to ~7.3 min as it warms. |
| Straggler workers + combine + compressed `saveRDS` |                                                                       ~31 min |

`../Data/make_many_ls.log` gets one line per finished chunk, so it tracks
completion. After the last chunk the master reads the chunks and does a
single-threaded compressed save, rewriting `LongShort.RData` (~300 MB in this
vintage); the log is quiet then, but `ps` shows the master busy on one core.
If the run stops in the signal loop, rerun with `prep_data = FALSE` to resume
from the chunks on disk.

The chunk files stay in `../Data/tmp2a_chunks/` after the run and are
overwritten by the next one; 2a never deletes them. Deleting that folder of
freshly written files from inside the container left stale online-only Dropbox
entries ("Resource deadlock avoided") that blocked the next run.

At `num_cores = 10`, `2a` runs in roughly half the time; see
[Sizing parallelism](#sizing-parallelism).

## Memory

Chapter 3 is the memory-critical part of the pipeline. An earlier single-process
design kept one R process alive across all stages, peaked near the machine limit
(~62 GB), and could be terminated by the out-of-memory killer during the work now
in `3a_PrepDMBenchmarks.R`. The current design bounds memory by running each
stage -- and, within Chapters 2-3 and Sections S2-SA, each child script -- as
its own `Rscript` process, so memory returns to the operating system at every
boundary and no stage
inherits an earlier one's allocator high-water mark. Within Chapter 3,
`make_DM_event_returns()` and `adj_R2_with_PPCA()` deserialize the multi-GB
mined-strategy RDS once and drop the enclosing object, and on Unix they fork
instead of spawning PSOCK workers, so the read-only panel is shared copy-on-write
rather than copied per worker; the non-Unix fallback is a PSOCK cluster capped at
two workers.

The equivalent calculations complete with no OOM at `num_cores = 4`. Aggregate R resident memory
(master plus 4 forked workers) historically peaks around **23-27 GB** during
the spanning work now run by `3e_DMSpanPCA.R`. A September 2026 run of `3e`
peaked at about 31 GB of system memory in use, roughly 26 GB above idle, which
is consistent with that band and well
under a 62 GB machine, with the fork workers running at ~100% CPU and ~2.3-5 GB
private each -- consistent with the read-only panel being shared rather than
copied. Chapter 2 holds around 22-23 GB during `2a` and drops to ~12 GB at each
child boundary.

### Parallel scripts, by memory

Every script that runs work in parallel, heaviest first, and the stretch to watch
for peak memory. The top group calls the large-panel fork helpers
(`make_DM_event_returns()` / `adj_R2_with_PPCA()` in `helpers/matching.R`), which
deserialize the multi-GB mined-strategy RDS once and, on Unix, share it across
workers copy-on-write -- the ~23-27 GB peak band. The bottom group runs its own
`makePSOCKcluster`/`makeCluster` over a multi-GB panel, where each worker holds a
separate copy.

| Script                      | Parallel work                                      | Footprint                               | In `MAIN.R`? |
| --------------------------- | -------------------------------------------------- | --------------------------------------- | ------------ |
| `3e_DMSpanPCA.R`            | 6× `make_DM_event_returns` + 1× `adj_R2_with_PPCA` | fork, shared panel (heaviest)           | precompute   |
| `3a_PrepDMBenchmarks.R`     | 3× `make_DM_event_returns`                         | fork, shared panel                      | yes          |
| `2a_CompustatToLongshort.R` | `foreach` over 29,315 signals                      | own PSOCK cluster, Compustat/CRSP panel | yes          |
| `3d_DMCorrelationsPCA.R`    | `parLapply` over correlation pairs                 | own `makeCluster`                       | precompute   |

On non-Unix systems the fork helpers fall back to a PSOCK cluster capped at two
workers, each copying the panel, so the top-group scripts are far more
memory-hungry off Unix. `Appendices/SA03_StructuralBreak.R` uses `foreach` syntax but runs
sequentially (`%do%`), so it is not parallel.

### Sizing parallelism

Parallel work uses `globalSettings$compute$num_cores`, currently 4. A conservative
planning heuristic is to budget roughly 5 GB of RAM per worker and keep the total
within available memory: for example, 4 workers on a machine with about 20 GB
free. The default `num_cores = 4` follows this rule, and the observed
23-27 GB Chapter-3 peak leaves ample headroom on a 62 GB machine.

Treat the 5 GB/worker figure as an upper-bound rule of thumb rather than a
measured requirement. Under the Unix fork backend the large read-only panel is
shared across workers instead of copied, so actual per-worker use is often lower;
the budget mainly covers the private memory a worker allocates while joining and
aggregating.

`num_cores` is the main runtime lever. `2a` dominates the total and scales with
worker count: its `foreach` runs at ~3.1 min per 1,000 signals at
`num_cores = 10` versus ~7.3 min at `num_cores = 4`, roughly halving `2a` from
~4h to ~2h. On a machine with more free RAM, raising `num_cores` is the
straightforward way to shorten the run; the fork-shared Chapter-3 peak leaves
room to do so. If a specific helper approaches the machine limit, pass a smaller
`ncores` to that helper rather than lowering the global setting, so the
multi-hour `2a` stage keeps full core count.

To measure a single script in a fresh process:

```bash
time Rscript 3e_DMSpanPCA.R
```

`time` reports elapsed time; peak resident memory needs a separate monitor
(for example `/usr/bin/time -v` where available, or sampling the process while
it runs).

## Rules of thumb

- `2a` dominates the runtime (~4h at `num_cores = 4`); `3e_DMSpanPCA.R`
  (~43 min) is the longest step in Chapter 3.
- Silence during `2a`'s straggler tail or combine/save phase, or during a
  Chapter-3 parallel event-return section, is not by itself evidence of a hang;
  check the process with `ps` before stopping it. Workers near 100% CPU or a
  master using ~1 core mean it is working.
- `../Data/make_many_ls.log` logs each finished `2a` chunk; after the last
  one, the combine and compressed save still take a while.
- Main-text Sections S2-S4 can be run independently for paper iteration,
  provided their upstream caches exist; together they take only a few minutes.
  `SA_Appendices.R` reads the Chapter 3 spanning cache; the slow correlation/PCA
  preparation runs under `runStages$precompute`.
- With effectively no swap, memory exhaustion has no slow thrashing phase.
  Chapter 3 stays at 23-27 GB at `num_cores = 4`, but it is still the stretch to
  watch if `num_cores` is raised or the vintage grows.
