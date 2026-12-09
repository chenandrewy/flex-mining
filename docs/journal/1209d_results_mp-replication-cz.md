# Results: replicating MP Table VI with the CZ signals

Date: 2026-12-09. Branch: `feat/ta-mp-replication` (off `feat/ta-jkp`). Earlier
comparison of CZ and JKP signals: [1209c_results_mp-table6-jkp.md](1209c_results_mp-table6-jkp.md).

## Question

How close can the Chen-Zimmermann (CZ) signals get to McLean and Pontiff (2016, Table VI)
when the predictors, portfolios, regression and sample follow MP as closely as possible?

## Setup

- **Predictors.** MP's 97 predictors, mapped to CZ names in CZ's
  `Comparison_to_MetaReplications.csv`, with CZ's renames (e.g. `IdioRisk` to `IdioVol3F`).
  All mapped predictors are kept whatever their returns. 90 have a CZ firm-level signal. The
  7 dropped are mergers and seasoned equity offerings (no CZ counterpart), and dividend yield,
  asset turnover, profit margin, change in profit margin and Z-score (CZ placebos, which are
  not in the CZ firm-level signal file).
- **Portfolios (`mp` rule).** MP follow the original papers less strictly than CZ. Each
  paper's stock filter from CZ's documentation (30 of the 90 predictors have one), extreme
  quintiles on all-stock breakpoints, and, for the 21 discrete signals, the stocks with the
  highest value against those with the lowest. The signal at the end of month t forms the
  portfolio held in month t + 1, rebalanced monthly; each leg needs at least 10 stocks.
- **Outcomes.** Equal-weighted means over the stocks in the long and short legs, in the
  holding month: log of the mean squared return (variance), log of mean shares traded
  (trading volume), log of mean shares traded times price (dollar volume), and 100 times
  the short leg's mean short-interest ratio less the long leg's.
- **Regression (MP's).** Each outcome on a post-sample dummy, equal to 1 after the original
  sample ends and up to publication, and a post-publication dummy, equal to 1 after
  publication. The two never overlap, so the post-publication coefficient is the complete
  change after publication relative to the in-sample period. Predictor fixed effects, plus
  month fixed effects except for short interest. Standard errors clustered by month, which is
  MP's "contemporaneous cross-sectional correlation between panel portfolio residuals".
- **Sample.** From each predictor's original sample start through December 2013, MP's
  sample end. Dates from CZ's documentation: July of the first sample year, December of the
  last sample year and of the publication year.

## Results

Main specification. MP's numbers are from their Table VI.

### Table 1. Coefficients

| Outcome                         | Post-sample, CZ | Post-sample, MP | Post-publication, CZ | Post-publication, MP |
| ------------------------------- | --------------- | --------------- | -------------------- | -------------------- |
| Variance                        | 0.041 (0.006)   | −0.054 (0.007)  | 0.041 (0.005)        | −0.065 (0.008)       |
| Trading volume                  | 0.005 (0.003)   | 0.092 (0.001)   | 0.030 (0.003)        | 0.187 (0.013)        |
| Dollar volume                   | −0.011 (0.005)  | 0.066 (0.007)   | 0.013 (0.004)        | 0.097 (0.007)        |
| Short minus long short interest | 0.385 (0.018)   | 0.166 (0.014)   | 0.739 (0.023)        | 0.315 (0.013)        |

### Table 2. Samples and the test that post-sample equals post-publication

| Outcome                         | p-value of S = P, CZ | p-value of S = P, MP | Observations, CZ | Observations, MP |
| ------------------------------- | -------------------- | -------------------- | ---------------- | ---------------- |
| Variance                        | 0.888                | 0.156                | 48,417           | 52,632           |
| Trading volume                  | 0.000                | 0.000                | 48,417           | 52,632           |
| Dollar volume                   | 0.000                | 0.000                | 48,417           | 52,632           |
| Short minus long short interest | 0.000                | 0.000                | 39,998           | 41,026           |

### Table 3. Robustness of the post-publication coefficient

Columns change one thing from the main specification: clustering by predictor and month,
the stricter CZ portfolio rule (`original`: the paper's quantile and NYSE breakpoints), and
the full sample through 2024.

| Outcome                         | Main          | Predictor and month clusters | CZ portfolio rule | Through 2024  |
| ------------------------------- | ------------- | ---------------------------- | ----------------- | ------------- |
| Variance                        | 0.041 (0.005) | 0.041 (0.056)                | 0.039 (0.005)     | 0.037 (0.005) |
| Trading volume                  | 0.030 (0.003) | 0.030 (0.035)                | 0.022 (0.003)     | 0.039 (0.003) |
| Dollar volume                   | 0.013 (0.004) | 0.013 (0.043)                | 0.001 (0.005)     | 0.047 (0.005) |
| Short minus long short interest | 0.739 (0.023) | 0.739 (0.182)                | 0.743 (0.023)     | 0.762 (0.018) |

The post-sample coefficients behave the same way (see the CSV).

## Interpretation

1. **The setup matches MP closely.** The sample is within about 8% of MP's for the volume
   outcomes and 3% for short interest, the standard errors are of the same size as MP's, and
   the S = P tests agree with MP's in every column (Table 2).
2. **Short interest replicates in sign and pattern, not in size.** It rises after the sample
   ends and rises further after publication, as in MP, but about twice as much (Table 1).
3. **Volume replicates in sign only after publication.** Trading volume and dollar volume rise
   after publication, as in MP, but by much less. Before publication, volume barely moves and
   dollar volume falls slightly (Table 1).
4. **Variance does not replicate.** It rises after the sample ends and after publication; MP
   find it falls (Table 1).
5. **MP's clustering understates the uncertainty.** Clustering by predictor as well as month
   makes the standard errors five to ten times larger, and only short interest stays clearly
   different from zero (Table 3). This applies to MP's own table too, since our month-clustered
   standard errors are of the same size as theirs.
6. **The portfolio rule and the sample end matter little** (Table 3).

## Checks

- Rebuilt long-short returns correlate with the CZ original-paper portfolios at a median of
  0.94 under the `mp` rule and 0.96 under the `original` rule (equal weights against the
  papers' own weights).

## Reproduce

From `code/`; only files in `Data/Raw` are needed:

1. `Rscript 2f_MPStyleTradingActivity.R` (about 10 minutes). Writes
   `Data/Processed/MPStyleTradingActivity.RDS`.
2. `Rscript Appendices/SA16_TradingActivityMPReplication.R` (under a minute). Writes
   `Results/Table_TradingActivityMPReplication.tex` (main specification, MP's layout) and
   every specification to `Data/Processed/trading_activity_mp_replication.csv`.
