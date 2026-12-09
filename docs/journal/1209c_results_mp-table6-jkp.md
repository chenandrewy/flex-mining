# Results: MP Table VI trading-activity regressions with JKP signals in place of CZ

Date: 2026-12-09. Branch: `feat/ta-jkp`. Plan and implementation notes:
[1209b_plan_mp-table6-jkp.md](1209b_plan_mp-table6-jkp.md).

## Question

The repository's version of McLean and Pontiff (2016, Table VI) on the Chen-Zimmermann (CZ)
published predictors (S3c) gets the opposite sign from MP for variance, trading volume and dollar volume.
One suspected reason is how CZ builds the signals. This entry asks what
happens if only the signal data change, from CZ to the Jensen-Kelly-Pedersen (JKP) stock-level
characteristics, and everything else stays as in the existing code.

## What was held fixed

All of the following come from the existing trading-activity code at `ecac9e0`
(`origin/MPTradingActivity`):

- **Predictor selection.** In-sample mean long-short return above 0.15 percent per month, at
  least 108 months after the sample ends, and at most the two predictors with the largest
  in-sample t-statistic per paper. For JKP the in-sample statistics come from JKP's published
  factor returns, and a paper is a JKP citation. CZ's predictability rating has no JKP
  counterpart and is not applied to JKP.
- **Dates.** Sample start is July of the first in-sample year. Sample end and publication
  date are December of the last in-sample year and of the publication year.
- **Portfolios.** The signal at the end of month t forms the portfolio held in month t + 1.
  The main rule is the `original` rule: each paper's stock filter, long-short quantile and
  NYSE breakpoints from the CZ documentation. A JKP characteristic takes the settings of the
  CZ predictor it matches in the JKP-CZ crosswalk; the 10 without a match get quintiles and
  no filter. Discrete signals use the stocks with the highest value against those with the
  lowest. Each leg needs at least 10 stocks.
- **Outcomes.** Equal-weighted means over the stocks in the long and short legs, measured in
  the holding month:
  - Variance: log of the mean squared monthly return.
  - Trading volume: log of mean shares traded.
  - Dollar volume: log of mean shares traded times price.
  - Long minus short volume: log mean volume of the long leg less that of the short leg.
  - Short minus long short interest: 100 times the mean short-interest ratio of the short leg
    less that of the long leg.
- **Regression.** Each outcome on a post-sample dummy and a post-publication dummy, with
  predictor fixed effects and, except for the two long-minus-short outcomes, month fixed
  effects. Standard errors are clustered by predictor and by month. Both dummies stay on
  after publication, so the post-publication coefficient is the change on top of the
  post-sample one.

## Samples

Four predictor sets. The two middle ones contain the same predictors, matched through the
JKP-CZ crosswalk, so comparing them isolates the signal construction. Comparing each with
the full set of its own library isolates the choice of predictors.

| Column       | Predictors                                            | Number | Predictor-months | Short-interest predictor-months |
| ------------ | ----------------------------------------------------- | ------ | ---------------- | ------------------------------- |
| CZ, all      | the CZ predictors                                     | 172    | 107,788          | 94,415                          |
| CZ, matched  | the CZ predictors that the matched JKP signals map to | 58     | 40,034           | 34,136                          |
| JKP, matched | JKP characteristics with a CZ match                   | 62     | 43,380           | 36,456                          |
| JKP, all     | JKP characteristics that pass the selection           | 82     | 56,974           | 47,622                          |

The matched sets differ slightly in size. Two JKP characteristics (`ivol_ff3_21d`,
`rvol_21d`) map to the same CZ predictor, and three of the CZ targets (`VarCF`,
`MomSeason`, `MomSeason06YrPlus`) fail the CZ selection. The months run from 1926 to 2024;
short interest starts in 1973.

## Results

Coefficients with standard errors in parentheses, `original` portfolio rule. MP's
numbers are from their Table VI. They use quintiles, data through 2013 and 97 predictors.

### Table 1. Change after the sample ends, before publication

| Outcome                         | CZ, all        | CZ, matched    | JKP, matched   | JKP, all       | MP     |
| ------------------------------- | -------------- | -------------- | -------------- | -------------- | ------ |
| Variance                        | 0.013 (0.018)  | 0.028 (0.021)  | 0.019 (0.020)  | 0.012 (0.016)  | −0.054 |
| Trading volume                  | −0.058 (0.022) | −0.004 (0.034) | 0.005 (0.031)  | −0.012 (0.025) | 0.092  |
| Dollar volume                   | −0.053 (0.028) | −0.041 (0.044) | −0.008 (0.041) | −0.004 (0.032) | 0.066  |
| Long minus short volume         | −0.085 (0.036) | −0.119 (0.063) | −0.016 (0.061) | 0.002 (0.051)  |        |
| Short minus long short interest | 0.521 (0.100)  | 0.477 (0.150)  | 0.384 (0.147)  | 0.331 (0.122)  | 0.166  |

### Table 2. Additional change after publication

The extra change at publication, on top of Table 1. MP report no counterpart, because their
post-sample dummy switches off at publication.

| Outcome                         | CZ, all       | CZ, matched   | JKP, matched   | JKP, all       |
| ------------------------------- | ------------- | ------------- | -------------- | -------------- |
| Variance                        | 0.007 (0.020) | 0.000 (0.028) | −0.015 (0.017) | −0.026 (0.014) |
| Trading volume                  | 0.031 (0.018) | 0.087 (0.033) | 0.055 (0.023)  | 0.053 (0.019)  |
| Dollar volume                   | 0.043 (0.025) | 0.100 (0.043) | 0.089 (0.032)  | 0.076 (0.024)  |
| Long minus short volume         | 0.054 (0.034) | 0.126 (0.055) | 0.050 (0.053)  | 0.000 (0.047)  |
| Short minus long short interest | 0.291 (0.113) | 0.204 (0.130) | 0.252 (0.117)  | 0.244 (0.100)  |

### Table 3. Total change after publication, compared with MP

The sum of Tables 1 and 2: the change after publication relative to the in-sample period.
This is what MP's post-publication coefficient measures. Standard errors come from the same
regressions' clustered covariance matrix.

| Outcome                         | CZ, all        | CZ, matched   | JKP, matched  | JKP, all       | MP     |
| ------------------------------- | -------------- | ------------- | ------------- | -------------- | ------ |
| Variance                        | 0.020 (0.028)  | 0.028 (0.035) | 0.004 (0.026) | −0.014 (0.020) | −0.065 |
| Trading volume                  | −0.028 (0.027) | 0.083 (0.045) | 0.060 (0.034) | 0.041 (0.025)  | 0.187  |
| Dollar volume                   | −0.010 (0.032) | 0.059 (0.048) | 0.081 (0.042) | 0.072 (0.032)  | 0.097  |
| Long minus short volume         | −0.031 (0.039) | 0.008 (0.066) | 0.033 (0.056) | 0.002 (0.048)  |        |
| Short minus long short interest | 0.811 (0.159)  | 0.682 (0.212) | 0.636 (0.199) | 0.575 (0.164)  | 0.315  |

### Table 4. Additional change after publication under the other portfolio rules

Same as Table 2, but with portfolios formed the way 2a forms them for the mined signals:
extreme deciles for every predictor, or deciles with highest against lowest value for
discrete predictors ("categories").

| Outcome                         | Rule       | CZ, all       | CZ, matched   | JKP, matched   | JKP, all       |
| ------------------------------- | ---------- | ------------- | ------------- | -------------- | -------------- |
| Variance                        | categories | 0.009 (0.020) | 0.007 (0.024) | −0.016 (0.016) | −0.026 (0.014) |
|                                 | deciles    | 0.018 (0.019) | 0.006 (0.024) | −0.017 (0.017) | −0.026 (0.015) |
| Trading volume                  | categories | 0.033 (0.022) | 0.105 (0.038) | 0.051 (0.035)  | 0.045 (0.029)  |
|                                 | deciles    | 0.046 (0.024) | 0.106 (0.039) | 0.055 (0.035)  | 0.048 (0.029)  |
| Dollar volume                   | categories | 0.044 (0.032) | 0.120 (0.058) | 0.101 (0.048)  | 0.077 (0.040)  |
|                                 | deciles    | 0.063 (0.036) | 0.122 (0.059) | 0.102 (0.048)  | 0.076 (0.040)  |
| Long minus short volume         | categories | 0.085 (0.039) | 0.160 (0.057) | 0.082 (0.059)  | 0.023 (0.053)  |
|                                 | deciles    | 0.113 (0.040) | 0.164 (0.058) | 0.093 (0.058)  | 0.031 (0.053)  |
| Short minus long short interest | categories | 0.263 (0.117) | 0.204 (0.142) | 0.222 (0.130)  | 0.223 (0.113)  |
|                                 | deciles    | 0.295 (0.131) | 0.221 (0.144) | 0.242 (0.131)  | 0.239 (0.113)  |

## Interpretation

1. **The results are generally messy.** Short interest is robust: it has MP's sign in every
   column, under every portfolio rule, before and after publication. Variance and volume are
   not: their coefficients are mostly close to zero and change sign across columns
   (Tables 1 to 4).
2. **JKP's signals are not clearly more consistent with MP.** JKP gets MP's signs for the
   total change after publication (Table 3), but only short interest and dollar volume are
   clearly different from zero. Before publication it matches MP only for short interest
   (Table 1).
3. **The predictor set seems to matter somewhat.** Restricting CZ to the predictors that JKP
   also covers shifts the volume coefficients noticeably; restricting JKP to the
   characteristics that CZ also covers changes less (Tables 1 to 3).
4. **The portfolio rule matters little** (Table 4 against Table 2).

## Checks

- **CZ reproduces the earlier run.** Under the categories rule, the earlier S3c run has
  −0.0447, 0.0288 (volume), −0.0412, 0.0379 (dollar volume) and 0.490, 0.272 (short
  interest) for the post-sample and additional post-publication coefficients. This run gives
  −0.044, 0.033, then −0.045, 0.044, then 0.492, 0.263. The samples differ slightly (107,788
  against 101,714 predictor-months) because S3c also requires the mined benchmark.
- **JKP signals are read correctly.** Rebuilding JKP's own factors (equal-weighted terciles
  on NYSE breakpoints) from the stock file and CRSP returns matches JKP's published
  equal-weighted factors with a median correlation of 0.978 (lowest 0.85).
- **CZ portfolios match the papers.** Under the `original` rule, the rebuilt CZ long-short
  returns correlate with the CZ original-paper portfolios at a median of 0.99.

## Reproduce

From `code/`:

1. The local cleaning block of `1_Download_and_Clean.R` (lines 65 to 163), without the
   WRDS and download parts, writes `czsum_allpredictors.RDS` and `czret_keeponly.RDS`.
2. `Rscript 2d_PublishedTradingActivity.R` (about 15 minutes).
3. `Rscript 2e_JKPPublishedTradingActivity.R` (about 10 minutes).
4. `Rscript Appendices/SA15_TradingActivityJKP.R` (about 1 minute). Writes
   `Results/Table_TradingActivityJKP_{original,categories,deciles}.tex` and every
   specification, including the opposite fixed-effect choice, to
   `Data/Processed/trading_activity_jkp_models.csv`.
