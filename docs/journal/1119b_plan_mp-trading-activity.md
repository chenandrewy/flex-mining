# Plan: McLean–Pontiff-style trading-activity regressions (published vs. matched data-mined)

Date: 2026-11-19. Branch: `MPTradingActivity`. Status: implemented, not yet run end to end
(needs a full chapter-2 and chapter-3 run).

## Implementation notes (2026-12-04) — where the code departs from the plan below

- **Mined-signal measures are computed in 2a, not rebuilt in 3f.** `make_many_ls()` calls
  `leg_trading_activity()` (`code/helpers/trading_activity.R`) on the stocks it has just
  ranked and 2a writes `<dataVersion> TradingActivity.RDS` (signalid × month). The holding-
  month traits are merged into `tmpAllDat.fst` in 2a's data-prep block. This needs a full
  chapter-2 rerun, and 2a now needs the Chen-Zimmermann signal file (for short interest).
- **3a saves the pair list** as `matched_uncorr_pairs.RDS`; 3f reads it and checks its
  fingerprint against `raw_dm_benchmarks.RDS`.
- **3f** only builds the published side and merges. Plan steps 2.1–2.3 no longer apply.
- **Short-interest scale.** CZ `ShortInterest` is −1e6 × (shares shorted / shares
  outstanding). `load_stock_traits()` rescales, stops if the median ratio is implausible,
  and sets ratios above one (0.02% of observations) to missing.
- **Minimum leg size for published signals.** Months with fewer than
  `minNumStocks / 2 = 10` stocks in either decile leg are dropped.
- **CZ signal file (2026-12-04, after merging `main`).** `1_Download_and_Clean.R` downloads
  the signed firm-level file whole to `../Data/Raw/CZSignals.parquet` (one request, 1.8 GB).
  `openap$dl_signal()` for all kept predictors was tried first and fails with HTTP 429:
  it needs about 4,000 range requests for 198 of the file's 211 columns. 2a and 3f read
  single columns from the parquet; `find_cz_signal_file()` is gone.
- **Branch.** `main` (PR #25: Hugging Face downloads, `helpers/driver.R`) was merged into
  `MPTradingActivity`; the drivers and S3c/S3d/3f use `require_files()` / `run_script()`.
- **Benchmarks and leg rules (2026-12-07).** The decile rule loses the discrete predictors
  (27 of 172), and the matched benchmark exists for 138 predictors only. 3a now also saves
  `accounting_t2_uncorr_pairs.RDS`; 3f builds both benchmarks (`matched`, `broad`) and two
  published-leg rules (`_pub` deciles; `_pubcat` deciles for continuous, highest against
  lowest signal value for discrete). S3c estimates six specifications (2 benchmarks ×
  Deciles / Continuous / Categories) and caches coefficient tables, not fitted objects;
  S3d writes one table each. Broad + Categories covers 171 of 172 predictors.
- **Four-column table and outcome choice (2026-12-07).** `Table_TradingActivityPanels.tex`
  has one panel per outcome and columns academic / data mining (|t| > 2) / uncorrelated
  data mining / academic minus uncorrelated, on the broad benchmark with the category rule.
  3a now saves `accounting_t2_pairs.RDS` (with `rho`; 3f applies the correlation screen
  itself) in place of `accounting_t2_uncorr_pairs.RDS`. 3f and S3c carry every outcome 2a saved; the
  `outcomes` vector at the top of S3d chooses the panels; outcomes are defined once in `trading_activity_outcomes`
  (`helpers/trading_activity.R`). The helper also computes `vol_ls` (log mean volume long
  minus short); it becomes available for the mined signals after the next chapter-2 run.

Tested: 2a on the two-signal shortlist under a test output name (parallel workers; leg sizes
and months in `TradingActivity.RDS` equal those in `LongShort.RData`); 3f on that output with
a stand-in pair list and benchmark panel; S3c and S3d earlier on a placebo benchmark.
Not tested: a full chapter-2 run, the new `saveRDS` in 3a, and 3f on the real pair list.

---

## Context

S3a/S3b estimate MP-style decay regressions of long-short **returns** on post-sample and
post-publication dummies, for published predictors, their matched data-mined (DM) benchmark,
and the difference. We add the analogue of McLean & Pontiff (2016) Table VI: the same
regressions with **trading activity** of the stocks in each predictor portfolio as the
dependent variable — variance, trading volume, dollar volume, short interest — for our
sample, for published predictors and for the matched-uncorrelated DM predictors (benchmark
A4, Panel (b) of Table 3). The question: does trading activity rise after publication in
published-predictor stocks by more than in stocks of equally "good-looking" mined signals?

MP Table VI spec (read from the paper):
- Variance = monthly return squared; Trading Volume = shares traded; Dollar Volume = shares
  traded × price. Average each across stocks in **either** leg, per predictor-month; take the
  **log**. Predictor FE + time FE.
- Short interest = shares shorted / shares outstanding. Dependent variable = mean in the
  **short** leg − mean in the **long** leg, ×100. Predictor FE, **no** time FE.
- Regressors: post-sample dummy and post-publication dummy.

Decisions already made (user): published legs = extreme **deciles** (same rule as DM);
short interest from the **CZ `ShortInterest`** firm-level signal; **stay on the current
`MPTradingActivity` base** (legacy CRSP, no `helpers/driver.R`).

Main obstacle: stock-level leg membership is saved nowhere (only long-short returns), so legs
must be rebuilt for both sides. Trading-activity aggregates are computed on the fly per
signal; memberships are not stored.

## New files

Chapter 3 letters a–e and S3a–b are taken, so:

| File | Role |
|---|---|
| `code/helpers/trading_activity.R` | Shared functions (leg assignment, aggregation) |
| `code/3f_PrepTradingActivity.R` | Slow precompute → `../Data/Processed/trading_activity_panel.RDS` |
| `code/S3c_TradingActivityModels.R` | Regressions → `../Data/Processed/trading_activity_models.RDS` |
| `code/S3d_TradingActivityTables.R` | TeX → `../Results/Table_TradingActivity.tex` |

Edits to existing files: `3_Precompute.R` (run 3f after 3a), `S3_Learning.R` (run S3c, S3d;
check the panel file exists), `code/docs/exhibit_map.md`, `code/docs/intermediate-data-inventory.md`,
and a journal entry `docs/journal/1119b_plan_mp-trading-activity.md` (copy of this plan,
repo convention). No change to `2a` or `1_Download_and_Clean.R`.

## Step 1 — `helpers/trading_activity.R`

- `load_stock_traits()`: from `../Data/Raw/crspm.RData` (already has `vol, prc, shrout, ret`)
  build `permno, yearm, var = (ret/100)^2, vol, dolvol = vol*abs(prc)`; set non-positive
  `vol`/`dolvol` to NA only inside the log step, not here. Merge
  `shortint = -ShortInterest` from
  `../Data/Raw/TimeFERobustness/opensourceap/signed_predictors_dl_wide-2024_10.parquet`
  (arrow, read only `permno, yyyymm, ShortInterest`). At implementation, confirm against
  `SignalDoc.csv` that the signed column is exactly −(shares shorted / shrout); stop if the
  un-signed values are not in [0, ~1].
  `vol` stays in native CRSP units with a comment: logs + FE make the constant unit
  irrelevant, but vintages (legacy hundreds vs. CIZ shares, see `1119a`) must not be mixed.
- `assign_extreme_legs(dt, portnum = 10)`: the ranking rule from `signal_to_ports()`
  (`2a_CompustatToLongshort.R:255-265`) — `rank(signal, ties.method='min')`,
  `group = floor(rank*portnum/(n+1)) + 1`, group 1 = short, group `portnum` = long — after the
  same filter (`!is.na(signal), !is.na(ret), is.finite(signal)`), but **keeping `permno`**.
- `aggregate_traits(legs, traits, flip = FALSE)`: per month returns
  `log_var, log_vol, log_dolvol` (log of the equal-weighted mean over long ∪ short stocks),
  `si_short_minus_long = 100*(mean shortint short − mean shortint long)`, and
  `nstock_long, nstock_short`. `flip = TRUE` swaps legs (DM pairs with `sign == -1`).
  Months with an empty leg are dropped.

Traits are measured in the **holding month** (same month as the return in S3a), equal-weighted
across stocks as in MP, regardless of the predictor's `sweight`.

## Step 2 — `3f_PrepTradingActivity.R`

Inputs: `raw_dm_benchmarks.RDS`, `dmcomp_sumstats.RDS`, `czsum_allpredictors.RDS`,
`czret_keeponly.RDS`, `<dataVersion> LongShort.RData` (for `signal_list`), `crspm.RData`,
`CompustatAnnual.RData`, the CZ parquet.

1. **Matched pairs.** Recompute `matched_uncorr_pairs` exactly as
   `Appendices/SA13_MPStyleRegsIndividualDM.R:20-75` does
   (`build_matched_uncorr_pair_data()`, `helpers/matching.R:495`) and assert
   `matched_pair_fingerprint()` equals `raw_dm_benchmarks$metadata$matched$pair_fingerprint_sha256`.
   Gives `pubname, sweight, matched_name (signalid), sign`.
2. **DM stock panel.** `tmpAllDat.fst` is a deleted temp file, and 2a is a script, not a
   library. Extract the data-prep block (`2a:509-636`) and `dataset_to_signal()`
   (`2a:143-223`) into `helpers/` functions called by both 2a and 3f (pure move, no logic
   change; verify 2a output unchanged on a small `signal_list` subset). 3f calls the prep
   function to build the permno × `ret_yearm` panel in memory.
3. **DM traits.** For each distinct `matched_name`: look up `signal_form, v1, v2` in
   `signal_list`, build the signal with `dataset_to_signal()`, `assign_extreme_legs()`,
   `aggregate_traits()` (both orientations cheaply, or once and flip SI sign).
   Parallelise with `foreach` like 2a. Sanity check: recomputed `nstock_long/short` and the
   EW long-short return match `LongShort.RData$ret` for the same `signalid`.
   Then per `pubname × month`: equal-weight average across that predictor's matched signals
   (same aggregation as `aggregate_matched_pairs`, `3a:224-239`), with `n_dm_available`.
4. **Published traits.** For each `pubname` in `raw_dm_benchmarks$matched`: read its column
   from the CZ parquet (signed, so high = long), shift signal month t → holding month t+1,
   join CRSP `ret`, `assign_extreme_legs(portnum = 10)`, `aggregate_traits()`.
   `Price`, `Size`, `STreversal` are not in the parquet: build from `crspm`
   (`-log(abs(prc))`, `-log(me)`, `-ret`). Signals with too few distinct values for both
   deciles to be populated drop out; record and report them (`n_pub_dropped`, names).
   Sanity check: correlation of the rebuilt EW decile long-short return with
   `czret_keeponly` return per predictor, saved in metadata (not asserted).
5. **Save** `trading_activity_panel.RDS`: list(`panel` = `pubname, calendarDate, eventDate,
   sampstart, sampend, pubdate, {log_var, log_vol, log_dolvol, si}_pub, …_dm`,
   `n_dm_available`; `metadata` = pair fingerprint, dropped signals, coverage, check stats).

## Step 3 — `S3c_TradingActivityModels.R`

Mirror `S3a_MPStyleDecayModels.R:24-69`:
- `postSample = calendarDate >= sampend`, `postPub = calendarDate >= pubdate`, filter
  `calendarDate >= sampstart`, complete cases on pub **and** DM value per outcome
  (identical sample across the three columns; keep S3a's equal-nobs assertion).
- For each outcome y ∈ {log_var, log_vol, log_dolvol, si}:
  `fixest::feols(y ~ postSample + postPub | FE, cluster = ~pubname + calendarDate)` with
  lhs = published, DM, published − DM.
  Baseline FE as in MP: `pubname + calendarDate` for the three log outcomes, `pubname` only
  for short interest. Also fit and save the opposite time-FE choice for every outcome
  (robustness, not tabulated by default).
- Short-interest sample starts when CZ `ShortInterest` coverage starts; record the first
  month and N per outcome in metadata.
- Save fits + metadata to `trading_activity_models.RDS`.

Note for interpretation: with time FE the published-only column is identified off staggered
publication dates, exactly as in MP; the difference column nets out anything common to
matched mined portfolios.

## Step 4 — `S3d_TradingActivityTables.R`

Custom `writeLines` booktabs table in the style of `make_combined_table()`
(`S3b_MPStyleDecayTables.R:24-96`; reuse its `fmt()` via `MP_TABLE_FUNCTIONS_ONLY=true`, the
pattern SA14 uses). One table, three panels (Published / Matched Data-Mined / Published minus
Data-Mined) × four columns (Variance, Trading Volume, Dollar Volume, Short − Long Short
Interest). Rows: Post-Sample, SE, Post-Pub (Add'l), SE, Observations, Signals, Within R²,
Predictor FE, Time FE. Honour `MP_TABLE_OUTPUT_DIR`. First line `% GENERATED -- do not hand-edit`.

## Prerequisites / risks

- `LongShort.RData`, `dmcomp_sumstats.RDS`, `raw_dm_benchmarks.RDS` are **not on this
  machine**; chapters 2 and 3 (≈2–4 h + minutes) must be rerun, or the files synced, before 3f.
- Published decile legs are a uniform reconstruction, not the original-paper portfolios
  behind the S3a returns; discrete signals drop out. The table's signal count will be below
  173 and must be stated in the note.
- Runtime of 3f: one signal build per distinct matched DM signal (likely a few thousand) —
  tens of minutes parallelised; published side ≈170 parquet column reads.
- Stale branch: `cleaningUp` helpers are deliberately not used; `S3_Learning.R` here uses
  plain `file.exists` checks.

## Verification

1. Refactor check: run 2a on a ~50-signal subset before/after extracting the helpers;
   `all.equal` on the returns.
2. 3f internal checks (above): pair fingerprint assertion; DM `nstock`/EW return match
   against `LongShort.RData`; published rebuilt-vs-`czret` return correlations (expect high
   for continuous signals — inspect the lowest ten).
3. Eyeball levels: mean in-sample `si_pub` should be positive and of the order of MP's 0.14%;
   `log_vol`/`log_dolvol` trend upward before time FE.
4. Replication sanity: published-only columns with MP's FE should give positive post-pub
   coefficients for volume, dollar volume and short interest (MP: 0.187, 0.097, 0.315) — a
   sign/magnitude check, not an exact match (different sample, deciles, clustering).
5. `Rscript S3_Learning.R` from `code/` end to end; compile the generated `.tex` in the paper.
