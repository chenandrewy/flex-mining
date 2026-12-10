# Results: replicating MP Table VI with the CZ signals

Date: 2026-12-09. Branch: `feat/ta-mp-replication` (off `feat/ta-jkp`). Earlier
comparison of CZ and JKP signals: [1209c_results_mp-table6-jkp.md](1209c_results_mp-table6-jkp.md).

## Summary

- Short interest is robust: it rises after the sample ends and after publication with CZ or
  JKP signals, in every specification, and in both of MP's versions of the table.
- Variance and volume depend on the measure, even within MP: variance rises after publication
  in MP's working paper and falls in the published version.
- Neither the CZ signals (this entry) nor the JKP signals ([1209c](1209c_results_mp-table6-jkp.md)) reproduce the
  published table's variance decline or the size of its volume effects. Ranks do not help:
  they match the working paper's signs, and the published table most likely uses logs of
  levels, as its text says, with a caption left over from the working paper.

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

## MP's two versions of the table

MP's working paper (McLean and Pontiff, May 2013, Table 6) and the published version (Journal
of Finance 2016, Table VI) report the same regression with different trait measures, and the
variance result has opposite signs.

| Version        | Measure                                                                                | Predictors and sample       |
| -------------- | -------------------------------------------------------------------------------------- | --------------------------- |
| Working paper  | mean percentile rank of the leg stocks, divided by the predictor's in-sample mean rank | 82 predictors, through 2011 |
| Published (JF) | log of the mean level of the leg stocks                                                | 97 predictors, through 2013 |

| Outcome                         | Post-sample, WP | Post-publication, WP | Post-sample, JF | Post-publication, JF |
| ------------------------------- | --------------- | -------------------- | --------------- | -------------------- |
| Variance                        | 0.006 (0.004)   | 0.012 (0.004)        | −0.054 (0.007)  | −0.065 (0.008)       |
| Turnover (WP), volume (JF)      | 0.010 (0.015)   | 0.025 (0.013)        | 0.092 (0.001)   | 0.187 (0.013)        |
| Dollar volume                   | 0.025 (0.014)   | 0.031 (0.012)        | 0.066 (0.007)   | 0.097 (0.007)        |
| Short minus long short interest | 0.372 (0.270)   | 0.935 (0.450)        | 0.166 (0.014)   | 0.315 (0.013)        |

The published caption still begins "We perform monthly ranks based on turnover, dollar value
of trading volume, and stock return variance," carried over from the working paper, while the
published text says the dependent variables are logs. The working paper uses random effects
and month-clustered standard errors.

## Results

Main specification, which follows the published version. MP's numbers are from their published Table VI.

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

Columns change one thing from the main specification: the stricter CZ portfolio rule (`original`: the paper's quantile and NYSE breakpoints), and
the full sample through 2024.

| Outcome                         | Main          | CZ portfolio rule | Through 2024  |
| ------------------------------- | ------------- | ----------------- | ------------- |
| Variance                        | 0.041 (0.005) | 0.039 (0.005)     | 0.037 (0.005) |
| Trading volume                  | 0.030 (0.003) | 0.022 (0.003)     | 0.039 (0.003) |
| Dollar volume                   | 0.013 (0.004) | 0.001 (0.005)     | 0.047 (0.005) |
| Short minus long short interest | 0.739 (0.023) | 0.743 (0.023)     | 0.762 (0.018) |

The post-sample coefficients behave the same way (see the CSV).

## Interpretation

What this entry adds to [1209c](1209c_results_mp-table6-jkp.md):

1. **Following MP's design closely does not close the gap.** Our regressions have nearly as
   many predictor-months as MP's (48,417 against 52,632, and 39,998 against 41,026 for short
   interest) and reach the same conclusions on whether the post-sample and post-publication
   changes differ (Table 2). Yet variance keeps the opposite sign and the volume effects stay
   far smaller (Table 1).
2. **The CZ replication sides with MP's working paper on variance**, not the published version
   (Tables 1 and 4).
3. **The portfolio rule and the sample end matter little** (Table 3).

## Alternative trait measures

`Appendices/SA17_TradingActivityMPTraitVariants.R` reruns the main specification with the
leg's traits summarized three other ways: the mean of the stocks' logs, the mean of their
percentile ranks (ranked each month across all CRSP stocks), those ranks divided by the
predictor's mean rank over its original sample (the working paper's measure), and traits measured in the month the portfolio is formed rather than held. Its log-of-mean
baseline reproduces 2f exactly.

### Table 4. Coefficients under alternative measures (traits of the holding month)

MP columns: the published version for the log of the mean, the working paper for the scaled
rank (whose turnover row is the working paper's only volume measure).

| Outcome        | Measure      | Post-sample    | Post-publication | MP post-sample | MP post-publication |
| -------------- | ------------ | -------------- | ---------------- | -------------- | ------------------- |
| Variance       | log of mean  | 0.041 (0.006)  | 0.041 (0.005)    | −0.054         | −0.065              |
|                | mean of logs | 0.029 (0.003)  | 0.033 (0.003)    |                |                     |
|                | rank         | 0.001 (0.000)  | 0.002 (0.000)    |                |                     |
|                | scaled rank  | 0.003 (0.001)  | 0.005 (0.001)    | 0.006          | 0.012               |
| Trading volume | log of mean  | 0.005 (0.003)  | 0.030 (0.003)    | 0.092          | 0.187               |
|                | mean of logs | 0.048 (0.004)  | 0.057 (0.004)    |                |                     |
|                | rank         | 0.006 (0.001)  | 0.005 (0.000)    |                |                     |
|                | scaled rank  | 0.012 (0.001)  | 0.011 (0.001)    |                |                     |
| Turnover       | rank         | 0.001 (0.000)  | 0.000 (0.000)    |                |                     |
|                | scaled rank  | 0.002 (0.001)  | 0.001 (0.001)    | 0.010          | 0.025               |
| Dollar volume  | log of mean  | −0.011 (0.005) | 0.013 (0.004)    | 0.066          | 0.097               |
|                | mean of logs | 0.023 (0.007)  | 0.030 (0.006)    |                |                     |
|                | rank         | 0.003 (0.001)  | 0.001 (0.001)    |                |                     |
|                | scaled rank  | 0.008 (0.001)  | 0.006 (0.001)    | 0.025          | 0.031               |

Formation-month traits give nearly the same coefficients (see
`Data/Processed/trading_activity_mp_trait_variants.csv`).

1. **No measure gives the published version's falling variance.** Variance rises under every
   measure and timing, and ranks put the volume effects about an order of magnitude below the
   published ones.
2. **The scaled rank matches the working paper in sign, not in size.** All four coefficients
   for variance and dollar volume are positive, as in the working paper, but about half its
   size or less; turnover barely moves. The working paper's standard errors are larger than ours
   on every coefficient.
3. **The mean of logs moves volume toward the published version**, positive before and after
   publication, but still well below its size.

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
3. `Rscript Appendices/SA17_TradingActivityMPTraitVariants.R` (about 10 minutes, including the scaled ranks). Writes
   `Data/Processed/trading_activity_mp_trait_variants.csv`.
