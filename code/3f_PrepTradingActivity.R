# Prepare the trading-activity panel behind the McLean-Pontiff (2016, Table VI)
# style regressions: trading activity of the stocks in each published
# predictor's extreme portfolios, next to the same measures for its data-mined
# benchmarks. Benchmarks, as in the MP-style return tables:
#   matched  matched and uncorrelated mined signals (A4, Panel (b))
#   broad    |t| > 2 mined signals (A1), in *_dmall, and the uncorrelated ones
#            among them (A2, Panel (a)), in *_dm
# and three ways to form the published predictors' legs (see
# 2d_PublishedTradingActivity.R): *_pub (deciles), *_pubcat (categories for
# discrete predictors), *_puborig (the original paper's filter and quantile).
#
# How to run: normally run through 3_Precompute.R (after 3a) from code/.
# Inputs:  ../Data/Processed/raw_dm_benchmarks.RDS, matched_uncorr_pairs.RDS and
#          accounting_t2_pairs.RDS (3a), the versioned TradingActivity.RDS (2a),
#          and PublishedTradingActivity.RDS (2d)
# Outputs: ../Data/Processed/trading_activity_panel.RDS
#
# The stock-level work is done in chapter 2; this script averages the mined
# signals into benchmarks and lines everything up by predictor-month.

rm(list = ls())

source("0_Environment.R")
source("helpers/trading_activity.R")

mined_activity_path <- paste0(
  "../Data/Processed/", globalSettings$universe$dataVersion, " TradingActivity.RDS"
)
published_activity_path <- "../Data/Processed/PublishedTradingActivity.RDS"
require_files(
  c("../Data/Processed/raw_dm_benchmarks.RDS",
    "../Data/Processed/matched_uncorr_pairs.RDS",
    "../Data/Processed/accounting_t2_pairs.RDS",
    mined_activity_path, published_activity_path),
  "trading-activity"
)

mined_activity <- readRDS(mined_activity_path)
setkey(mined_activity, signalid)
# Every outcome 2a saved for the mined signals goes into the panel (an outcome
# added to helpers/trading_activity.R appears after the next chapter-2 run).
# S3d_TradingActivityTables.R chooses which of them to tabulate.
outcomes <- intersect(names(trading_activity_outcomes), names(mined_activity))
signed_outcomes <- outcomes[
  vapply(trading_activity_outcomes[outcomes], function(x) x$signed, logical(1))
]

benchmark <- readRDS("../Data/Processed/raw_dm_benchmarks.RDS")
matched_pairs <- readRDS("../Data/Processed/matched_uncorr_pairs.RDS")
broad_pairs <- readRDS("../Data/Processed/accounting_t2_pairs.RDS")
broad_uncorr_pairs <- apply_uncorrelated_screen(broad_pairs)
stopifnot(
  identical(
    matched_pair_fingerprint(matched_pairs),
    benchmark$metadata$matched$pair_fingerprint_sha256
  ),
  identical(
    accounting_t2_pair_fingerprint(broad_pairs),
    benchmark$metadata$accounting_t2$pair_fingerprint_sha256
  ),
  identical(
    accounting_t2_pair_fingerprint(broad_uncorr_pairs),
    benchmark$metadata$accounting_t2_uncorr$pair_fingerprint_sha256
  )
)

# One row per predictor-month of each benchmark's return panel, so the trading
# activity samples are subsets of the samples behind the return regressions.
panel <- rbind(
  as.data.table(benchmark$matched)[
    !is.na(published_ret_unscaled) & !is.na(matched_uncorr_ret_unscaled),
    .(benchmark = "matched", pubname, eventDate, calendarDate, sampstart,
      sampend, pubdate)
  ],
  as.data.table(benchmark$accounting_t2_uncorr)[
    !is.na(published_ret_scaled) & !is.na(dm_ret_scaled),
    .(benchmark = "broad", pubname, eventDate, calendarDate, sampstart,
      sampend, pubdate)
  ]
)
panel[, yyyymm := yearmon_to_yyyymm(calendarDate)]

# Published predictors -------------------------------------------------------
# Built by 2d_PublishedTradingActivity.R under three leg rules.

published <- readRDS(published_activity_path)
leg_rule_suffix <- c(deciles = "_pub", categories = "_pubcat", original = "_puborig")
pub_columns <- c(outcomes, "nstock_long", "nstock_short")
for (rule in names(leg_rule_suffix)) {
  x <- published$activity[
    leg_rule == rule, c("pubname", "yyyymm", pub_columns), with = FALSE
  ]
  setnames(x, pub_columns, paste0(pub_columns, leg_rule_suffix[[rule]]))
  panel <- merge(panel, x, by = c("pubname", "yyyymm"), all.x = TRUE)
}
panel <- merge(
  panel, published$settings[, .(pubname, discrete)], by = "pubname", all.x = TRUE
)

# Data-mined benchmarks ------------------------------------------------------
# Average across each predictor's mined signals, as the return benchmarks do.
# A pair with sign = -1 trades the mined signal upside down, which swaps its
# legs: that flips the outcomes that are a difference between the legs and
# leaves the either-leg averages unchanged.

benchmark_activity <- function(pairs, suffix) {
  out <- rbindlist(lapply(split(pairs, by = "pubname"), function(p) {
    x <- mined_activity[p, on = "signalid", nomatch = 0L]
    for (column in signed_outcomes) {
      set(x, j = column, value = x$sign * x[[column]])
    }
    x[, c(
      lapply(.SD, function(v) mean(v, na.rm = TRUE)),
      list(n_available = .N)
    ), by = .(pubname, yyyymm), .SDcols = outcomes]
  }))
  setnames(
    out, c(outcomes, "n_available"), paste0(c(outcomes, "n"), suffix)
  )
  out
}
broad_columns <- function(pairs) {
  pairs[, .(pubname, signalid = as.integer(dmname), sign = orientation)]
}

matched_dm <- benchmark_activity(matched_pairs[, .(
  pubname, signalid = as.integer(matched_name), sign
)], "_dm")
broad_dm <- merge(
  benchmark_activity(broad_columns(broad_uncorr_pairs), "_dm"),
  benchmark_activity(broad_columns(broad_pairs), "_dmall"),
  by = c("pubname", "yyyymm"), all = TRUE
)
dm_activity <- rbind(
  cbind(benchmark = "matched", matched_dm),
  cbind(benchmark = "broad", broad_dm),
  fill = TRUE
)

# Panel ----------------------------------------------------------------------

panel <- merge(
  panel, dm_activity, by = c("benchmark", "pubname", "yyyymm"), all.x = TRUE
)
# Means over all-missing values are NaN.
for (column in names(panel)) {
  if (is.double(panel[[column]])) {
    set(panel, which(is.nan(panel[[column]])), column, NA_real_)
  }
}
panel[, yyyymm := NULL]
setorder(panel, benchmark, pubname, calendarDate)

saveRDS(
  list(
    metadata = list(
      outcomes = outcomes,
      pair_fingerprint_sha256 = benchmark$metadata[
        c("matched", "accounting_t2", "accounting_t2_uncorr")
      ] %>% lapply(function(x) x$pair_fingerprint_sha256),
      published = published$metadata
    ),
    panel = panel
  ),
  "../Data/Processed/trading_activity_panel.RDS"
)
first_dm <- paste0(outcomes[1], "_dm")
first_pub <- paste0(outcomes[1], leg_rule_suffix)
print(panel[, .(
  predictor_months = .N,
  predictors = uniqueN(pubname),
  with_deciles = uniqueN(pubname[!is.na(get(first_pub[1])) & !is.na(get(first_dm))]),
  with_categories = uniqueN(pubname[!is.na(get(first_pub[2])) & !is.na(get(first_dm))]),
  with_original = uniqueN(pubname[!is.na(get(first_pub[3])) & !is.na(get(first_dm))])
), by = benchmark])
