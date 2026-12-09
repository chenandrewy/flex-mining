# Script runtimes and memory

How long each script in the `MAIN.R` chain takes and how much RAM it needs.

## RAM requirements

Every parallel step uses `globalSettings$compute$num_cores` workers (4 by
default). Budget **about 5 GB of RAM per core**, plus **~30 GB once** for
`2a`'s data prep, which runs in a single process whatever `num_cores` is. The
machine has effectively no swap, so running out of memory kills the run rather
than slowing it.

| Step                                     | Peak at `num_cores = 4` | Per worker | Notes                                         |
| ---------------------------------------- | ----------------------: | ---------: | --------------------------------------------- |
| `2a_CompustatToLongshort.R`, data prep   |                  ~30 GB |          — | One process; does not depend on `num_cores`.  |
| `2a_CompustatToLongshort.R`, signal loop |                  ~23 GB |      ~2 GB | The prep's ~15 GB stays held during the loop. |
| `3a_PrepDMBenchmarks.R`                  |                  ~30 GB |    ~4-5 GB | Forked workers; the heaviest per core.        |
| `3e_DMSpanPCA.R`                         |               ~23-27 GB |    ~2-5 GB | Forked workers.                               |
| `3d_DMCorrelationsPCA.R`                 |            not measured |          — | Its own cluster; each worker copies its data. |
| `2d`, `3f` (not parallel)                |                 ~4-5 GB |          — |                                               |

In practice: `num_cores = 4` needs ~32 GB free. On a 62 GB machine,
`num_cores = 10` ran `2a` at a ~37 GB peak; `3a` at 10 cores is estimated at
~55 GB but has not been measured. Figures measured December 2026, except `3e`
(September 2026).

## Runtimes

At `num_cores = 4` unless noted, on a 24-core / 62 GB machine. Chapter 1
re-downloads the data and is run only to refresh the vintage.

| Script                          |    Runtime | Notes                                                         |
| ------------------------------- | ---------: | ------------------------------------------------------------- |
| `2a_CompustatToLongshort.R`     | ~70-75 min | 29.5 min at `num_cores = 10` (measured); ~4h before Dec 2026. |
| `2c_TickerToLongshort.R`        |   ~1-2 min |                                                               |
| `2d_PublishedTradingActivity.R` |     ~5 min |                                                               |
| `3a_PrepDMBenchmarks.R`         |    ~10 min |                                                               |
| `3b_DataMiningSummary.R`        |    ~24 min |                                                               |
| `3c_FactorAdjustedDMPrep.R`     |     ~2 min |                                                               |
| `3d_DMCorrelationsPCA.R`        |    ~16 min |                                                               |
| `3e_DMSpanPCA.R`                |    ~43 min | The longest step in Chapter 3.                                |
| `3f_PrepTradingActivity.R`      |     ~3 min |                                                               |
| Sections S2-S4                  |     ~2 min | `SA_Appendices.R` adds ~2 min.                                |
| Time-FE robustness appendix     |     ~3 min | With its caches present; building them can require WRDS.      |
| `9_ExportDataToCsv.R`           |     ~1 min |                                                               |

The `2a` time at 4 workers is estimated from a 400-signal test. The last full
end-to-end run (September 2026, before the `2a` rewrite) took ~6h 14m.

## Notes

- `2a` logs one line per finished chunk of 50 signals to
  `../Data/make_many_ls.log`. After the last chunk it combines and saves for
  ~2 min with the log quiet. If it stops partway, rerun with
  `prep_data = FALSE` to resume from the chunks already saved.
- `2a` keeps its chunk files in `../Data/tmp2a_chunks/` and overwrites them on
  the next run. Don't delete that folder right after a run: deleting files
  Dropbox is still uploading left broken online-only entries ("Resource
  deadlock avoided") that blocked the next run.
- A quiet log is not by itself a hang. Check with `ps`: workers near 100% CPU,
  or the main process busy on one core, mean it is working.
- Each script runs in its own R process, so memory is returned between scripts.
- To time one script: `/usr/bin/time -v Rscript <script>` reports elapsed time
  and the peak memory of the main process (not its workers).
