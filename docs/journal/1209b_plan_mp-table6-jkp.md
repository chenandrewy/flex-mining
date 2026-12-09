# Plan: MP Table VI trading-activity regressions with JKP signals in place of CZ

Date: 2026-12-09. Branch: `feat/ta-jkp` (worktree `.wt/feat-ta-jkp`, off `feat/ta-speedup`
at `842f5bc`, which contains `origin/MPTradingActivity` = `ecac9e0`, "added original
implementations", 2026-12-09 14:45 CET; checked with `git ls-remote` the same day).
Status: implemented and run 2026-12-09; results in 1209c.

## Goal

The MP-style Table VI on the CZ published predictors (S3c) disagrees with McLean and Pontiff
(2016) in sign for variance, volume and dollar volume; only short interest agrees.

**Question: what changes when only the signal data are swapped, CZ → JKP?** Everything
else stays as in the existing trading-activity code: predictor selection, trait definitions, leg rules and filters,
minimum leg size, timing, dummies, fixed effects, clustering. Published predictors only.

Not changed (by decision): `helpers/trading_activity.R` outcome definitions (volume as
shares traded, log of mean levels, as in MP).

## Baseline specification (at `ecac9e0`)

- **Selection** (`1_Download_and_Clean.R:66-162`, `restrictInclSignals()` in
  `helpers/matching.R`): CZ predictability `1_clear` or `2_likely`; `Keep` = in-sample
  mean long-short return > 0.15 %/month and ≥ 108 post-sample months; at most the top 2
  predictors by in-sample t-stat per paper (Authors × Year × Journal).
- **Dates:** `sampstart` = July of the sample start year, `sampend` = December of the sample
  end year, `pubdate` = December of the publication year.
- **Legs** (`2d_PublishedTradingActivity.R`): three rules, but `S3c` runs only `Original`:
  - `deciles`, `categories`: no stock filter; every stock with a non-missing signal.
  - `original`: each paper's stock filter (price, exchange, share code, size) from
    `SignalDoc.csv`, the paper's long-short quantile (quintile if none recorded), NYSE
    breakpoints if the paper used them; discrete predictors top vs. bottom value.
- Signal month t → holding month t + 1; min `minNumStocks / 2` stocks per leg.
- Regression (`S3c`): `pub ~ postSample + postPub | pubname + calendarDate`
  (`pubname` only for SI); additive dummies; clustered by predictor and month.

## Universe check (2026-12-09)

| Item                                   | JKP                             | CZ (`CZSignals.parquet`)                         |
| -------------------------------------- | ------------------------------- | ------------------------------------------------ |
| Country                                | `USA` only                      | US                                               |
| shrcd 10/11, exchcd 1/2/3              | 94% of rows                     | median 93% per signal (68%–100%)                 |
| shrcd 12 (incorporated outside the US) | 6%                              | median 4.5% per signal                           |
| Other share or exchange codes          | 0.04% (halted/suspended months) | > 1% for 82 of 209 signals; 20–26% for trading-  |
|                                        |                                 | based ones (ADRs, REITs, funds, other exchanges) |
| Compustat-only firms (no permno)       | 4.9% (drop: no CRSP traits)     | none                                             |

CRSP codes: shrcd first digit = security type (1 ordinary common, 3 ADR, 4 trust or fund,
7 unit); second digit = issuer (0/1 ordinary, 2 incorporated outside the US, 4 closed-end
fund). exchcd 1/2/3 = NYSE/AMEX/Nasdaq; −1 = suspended, −2 = halted by the listing exchange.

So JKP's universe is narrower than CZ's for the unfiltered rules; under `original` the
paper filters apply to both alike.

## Steps

### 0. CZ inputs (local only, no WRDS, no download)

Run the cleaning block of `1_Download_and_Clean.R` (lines 66–162) on the files already in
`Data/Raw` to write `czsum_allpredictors.RDS` and `czret_keeponly.RDS`. Then run 2d
(about 15 min) for the CZ column. No change to either script; a scratch runner extracts the
lines.

### 1. Selection for JKP, the CZ rule

- In-sample mean and t-stat from JKP's published factor returns (`TimeFERobustness/jkp/`,
  `vw_cap`, the JKP default; percent per month) between `sampstart` and `sampend`.
- `Keep` = mean > 0.15 and ≥ 108 months after `sampend` (through the end of the return
  file).
- Top 2 by t-stat per paper; paper = the `cite` string in `factor_details.xlsx`.
- The predictability rating has no JKP equivalent; all 153 are cited predictors. Skipped.
- Dates: the CZ convention (July / December / December of year) from the parsed `in-sample
  period` and cite year (`jkp_factor_metadata()` in `Appendices/TimeFERobustness/estimate.R`).
- Report the count kept at each step next to CZ's.

### 2. `code/2e_JKPPublishedTradingActivity.R`: the JKP counterpart of 2d

- Read the selected characteristics from the CSV (`fread`, select), assert `excntry == "USA"`,
  sign by `direction`, join CRSP `prc, exchcd, shrcd, me, me_nyse20` of the signal month,
  shift to the holding month, join `load_stock_traits()`. Same as `signal_panel()` in 2d.
- Leg rules, same functions and arguments as 2d:
  - `deciles`, `categories`: as 2d. JKP has no `Cat.Form`; discrete = median distinct values
    per month below 20 (print the list).
  - `original`: settings of the matched CZ predictor (filter, quantile, NYSE breakpoints,
    discrete) through the JKP–CZ crosswalk in `estimate.R:562-640` (HXZ mnemonics plus six
    manual matches). Unmatched characteristics: 2d's default (quintile, no filter, all-stock
    breakpoints), flagged.
- Validation: rebuilt long-short return vs. the published JKP factor, correlation per
  characteristic.
- Output: `Data/Processed/JKPPublishedTradingActivity.RDS`, the layout of
  `PublishedTradingActivity.RDS`, plus `settings` with the crosswalk source per characteristic.

### 3. `code/Appendices/SA15_TradingActivityJKP.R`: regressions and table

- S3c's published regression, unchanged, on CZ and on JKP, for each leg rule (`Original`
  first).
- Columns: CZ | JKP | JKP crosswalk-matched only (separates predictor set from
  construction).
- Output: `Results/Table_TradingActivityJKP.tex` and a coefficient CSV.

## Checks

- Counts: characteristics kept at each selection step; with legs; with post-sample and
  post-pub months.
- Validation correlations; inspect the ten lowest.
- In-sample mean SI spread positive.
- CZ column reproduces the earlier S3c run of the published column (101,714 obs, 171
  signals for categories).

## Handoff notes for the implementing agent

### Ground rules

- Do not edit the existing trading-activity files: `2d_PublishedTradingActivity.R`, `helpers/trading_activity.R`,
  `S3c_TradingActivityModels.R`, `1_Download_and_Clean.R`, `config.R`. New files only:
  `code/2e_JKPPublishedTradingActivity.R`, `code/Appendices/SA15_TradingActivityJKP.R`,
  and a scratch runner for step 0. Copy (do not source) helpers that live inside
  `Appendices/TimeFERobustness/estimate.R`; `setup.R` functions may be sourced if that
  does not trigger downloads (check first).
- Run every script from `code/` (`Rscript 2e_...R`). Document how to run, inputs, outputs
  at the top of each script (house rule). No WRDS, no downloads: every input is on disk.
- Packages: data.table, dplyr, arrow, fixest, readxl, zoo are installed; duckdb is not.
  Do not install anything.
- Git: the worktree now uses relative links (repaired 2026-12-09) and works in the
  container. Commit on `feat/ta-jkp`; do not push.

### Where things are

| Need                            | Location                                                                                  |
| ------------------------------- | ----------------------------------------------------------------------------------------- |
| CZ cleaning block (step 0)      | `code/1_Download_and_Clean.R:66-162`; needs `source("0_Environment.R")` first; skip       |
|                                 | lines 1–65 (WRDS login, downloads) and 163+ (downloads, CRSP)                             |
| CZ selection                    | `restrictInclSignals()`, `code/helpers/matching.R:10`; settings in `config.R:62-67`       |
| Published leg builder to mirror | `code/2d_PublishedTradingActivity.R` (`signal_panel()`, `build_predictor()`, filter       |
|                                 | parsing of `SignalDoc.csv`'s `Filter` column)                                             |
| Regression to reuse verbatim    | `code/S3c_TradingActivityModels.R:63-97` (`build_reg_panel()` pub column only,            |
|                                 | `fit_outcome()`: `cluster = ~pubname + calendarDate`, FE per `trading_activity_outcomes`) |
| JKP metadata parsing            | `parse_period()`, `parse_first_year()` in `Appendices/TimeFERobustness/setup.R:151-175`;  |
|                                 | `jkp_factor_metadata()` in `estimate.R:149`                                               |
| JKP factor returns              | `Data/Raw/TimeFERobustness/jkp/[usa]_[all_factors]_[monthly]_[vw_cap].zip`;               |
|                                 | reader `jkp_returns()` + `read_zip_csv()`, `estimate.R:112-195`. Decimal units, already   |
|                                 | signed by `direction` (do not flip again)                                                 |
| JKP–CZ crosswalk                | `estimate.R:562-640`; needs `Data/Raw/TimeFERobustness/opensourceap/`                     |
|                                 | `Comparison_to_MetaReplications.csv` (on disk)                                            |
| JKP stock-level file            | `Data/Raw/jkp_data.csv.csv`: `id, eom (YYYY-MM-DD), excntry, gvkey, permno` + 153         |
|                                 | characteristic columns. Read with `fread(select = ...)`; a 5-column read takes ~20 s      |

### Pitfalls

- CRSP (`crspm.RData`) ends 2024-12; JKP runs to 2025-12. Traits, and so the panel, end
  2024-12.
- The CZ regression for the comparison column goes straight from 2d's
  `PublishedTradingActivity.RDS` plus `czsum_allpredictors.RDS` dates. Do not run 3f or
  S3c: they need the data-mining side (chapter 2, hours).
- 2d's `restrictInclSignals()` reads `czsum_allpredictors.RDS`, so step 0 must run first.
- The JKP leg rules must call the helpers with the same arguments 2d uses
  (`globalSettings$universe$portnum`, `min_stocks_per_leg = minNumStocks / 2`,
  `default_quantile = 0.2`).
- `month` keys are integer `yyyymm` in the helpers; `calendarDate` and the dates are
  `yearmon` in the regressions (see 3f for the conversion).

### Deliverable

- The table and CSV above, a short results note in this journal entry (counts, coefficient
  comparison CZ vs. JKP per outcome and leg rule, validation summary).
- Stop and report if the CZ column for `Original` looks implausible (e.g. far fewer
  than ~170 predictors) before building the JKP side on top of it.

## Implementation notes (2026-12-09)

Results are in [1209c_results_mp-table6-jkp.md](1209c_results_mp-table6-jkp.md).

- JKP CSV: `capx_gr2`, `capx_gr3` and `ebit_sale` contain quoted empty strings, so `fread`
  reads them as text even with `colClasses`. 2e converts them and asserts that only blanks
  are lost.
- 11 JKP characteristics have no `cite` (JKP's own variants, e.g. `op_at`, `ivol_capm_21d`)
  and drop out at the dates step.
- SA15 has a fourth column, *CZ, JKP-matched*: the CZ predictors that the matched JKP
  characteristics map to. Without it, predictor set and construction cannot be separated.
- Validation against JKP's published factors in 2e is not like-for-like (equal-weighted
  extreme legs against capped value-weighted NYSE terciles; median correlation 0.73). A
  scratch check that rebuilds JKP's equal-weighted NYSE terciles gives 0.978.
