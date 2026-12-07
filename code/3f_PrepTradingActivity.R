# Prepare the trading-activity panel behind the McLean-Pontiff (2016, Table VI)
# style regressions: trading activity of the stocks in each published
# predictor's extreme portfolios, next to the same measures for its data-mined
# benchmarks. Benchmarks, as in the MP-style return tables:
#   matched  matched and uncorrelated mined signals (A4, Panel (b))
#   broad    |t| > 2 mined signals (A1), in *_dmall, and the uncorrelated ones
#            among them (A2, Panel (a)), in *_dm
# and two ways to form the published predictors' legs:
#   *_pub     extreme deciles for every predictor. Most discrete predictors
#             cannot fill both deciles and drop out.
#   *_pubcat  extreme deciles for continuous predictors; for discrete ones the
#             stocks with the highest signal value against those with the lowest.
#
# How to run: normally run through 3_Precompute.R (after 3a) from code/.
# Inputs:  ../Data/Processed/raw_dm_benchmarks.RDS, matched_uncorr_pairs.RDS and
#          accounting_t2_pairs.RDS (3a), the versioned TradingActivity.RDS (2a),
#          and ../Data/Raw/{crspm.RData,CZSignals.parquet,SignalDoc.csv}
#          (1_Download_and_Clean.R)
# Outputs: ../Data/Processed/trading_activity_panel.RDS
#
# The mined signals' measures come from 2a, which computes them while it ranks
# the stocks. Traits are measured in the holding month and equal-weighted
# across stocks, whatever the predictor's own weighting.

rm(list = ls())

source("0_Environment.R")
source("helpers/trading_activity.R")

cz_signal_path <- "../Data/Raw/CZSignals.parquet"
mined_activity_path <- paste0(
  "../Data/Processed/", globalSettings$universe$dataVersion, " TradingActivity.RDS"
)
require_files(
  c("../Data/Processed/raw_dm_benchmarks.RDS",
    "../Data/Processed/matched_uncorr_pairs.RDS",
    "../Data/Processed/accounting_t2_pairs.RDS",
    mined_activity_path, "../Data/Raw/crspm.RData", cz_signal_path,
    "../Data/Raw/SignalDoc.csv"),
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
pubnames <- sort(unique(panel$pubname))
discrete_pubnames <- fread("../Data/Raw/SignalDoc.csv")[
  Cat.Form == "discrete", Acronym
]
panel[, discrete := pubname %in% discrete_pubnames]

# Published predictors -------------------------------------------------------
# Signals observed in month t form the portfolio held in month t + 1.

cz_signal_names <- names(arrow::open_dataset(cz_signal_path))
traits <- load_stock_traits()

# Not in CZSignals.parquet; signed like the others.
crsp_signals <- as.data.table(readRDS("../Data/Raw/crspm.RData"))[, .(
  permno = as.integer(permno),
  yyyymm = yearmon_to_yyyymm(yearm),
  Price = -log(abs(prc)),
  Size = -log(me),
  STreversal = -ret
)]

# The mined signals pass the common gate of at least minNumStocks / 2 stocks in
# each leg in every in-sample month (apply_common_gates). Published signals are
# held to the same number month by month, which removes the months in which a
# signal puts a handful of stocks in a leg.
min_stocks_per_leg <- globalSettings$benchmark$gates$minNumStocks / 2

pub_columns <- c(outcomes, "nstock_long", "nstock_short")
published_activity <- function(pubname, discrete) {
  if (pubname %in% cz_signal_names) {
    x <- setDT(arrow::read_parquet(
      cz_signal_path, col_select = c("permno", "yyyymm", all_of(pubname))
    ))
    setnames(x, pubname, "signal")
  } else if (pubname %in% names(crsp_signals)) {
    x <- crsp_signals[, .(permno, yyyymm, signal = get(pubname))]
  } else {
    return(NULL)
  }
  x <- x[is.finite(signal), .(
    permno = as.integer(permno), yyyymm = next_yyyymm(as.integer(yyyymm)), signal
  )]
  out <- leg_trading_activity(
    traits[x, on = .(permno, yyyymm), nomatch = 0L],
    portnum = globalSettings$universe$portnum,
    discrete = discrete,
    min_stocks_per_leg = min_stocks_per_leg
  )
  out[, c("yyyymm", pub_columns), with = FALSE][, pubname := pubname]
}

pub_deciles <- rbindlist(lapply(pubnames, published_activity, discrete = FALSE))
pub_categories <- rbind(
  pub_deciles[!pubname %in% discrete_pubnames],
  rbindlist(lapply(
    intersect(pubnames, discrete_pubnames), published_activity, discrete = TRUE
  ))
)
cat(
  "Published predictors with both legs, of", length(pubnames), ":",
  uniqueN(pub_deciles$pubname), "with deciles,",
  uniqueN(pub_categories$pubname), "with categories for discrete signals\n"
)
setnames(pub_deciles, pub_columns, paste0(pub_columns, "_pub"))
setnames(pub_categories, pub_columns, paste0(pub_columns, "_pubcat"))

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

panel <- merge(panel, pub_deciles, by = c("pubname", "yyyymm"), all.x = TRUE)
panel <- merge(panel, pub_categories, by = c("pubname", "yyyymm"), all.x = TRUE)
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
      portnum = globalSettings$universe$portnum,
      published_min_stocks_per_leg = min_stocks_per_leg
    ),
    panel = panel
  ),
  "../Data/Processed/trading_activity_panel.RDS"
)
first_dm <- paste0(outcomes[1], "_dm")
first_pub <- paste0(outcomes[1], c("_pub", "_pubcat"))
print(panel[, .(
  predictor_months = .N,
  predictors = uniqueN(pubname),
  with_deciles = uniqueN(pubname[!is.na(get(first_pub[1])) & !is.na(get(first_dm))]),
  with_categories = uniqueN(pubname[!is.na(get(first_pub[2])) & !is.na(get(first_dm))])
), by = benchmark])
