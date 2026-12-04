# Prepare the trading-activity panel behind the McLean-Pontiff (2016, Table VI)
# style regressions: variance, trading volume, dollar volume, and short interest
# of the stocks in each published predictor's extreme portfolios, next to the
# same measures for its matched and uncorrelated data-mined signals (benchmark
# A4, the benchmark of Panel (b) in the MP-style return tables).
#
# How to run: normally run through 3_Precompute.R (after 3a) from code/.
# Inputs:  ../Data/Processed/raw_dm_benchmarks.RDS and matched_uncorr_pairs.RDS
#          (3a), the versioned TradingActivity.RDS (2a), and
#          ../Data/Raw/{crspm.RData,CZSignals.parquet} (1_Download_and_Clean.R)
# Outputs: ../Data/Processed/trading_activity_panel.RDS
#
# The mined signals' measures come from 2a, which computes them while it ranks
# the stocks. Published legs are built here by applying the same extreme-decile
# rule to the Chen-Zimmermann signals. Traits are measured in the holding month
# and equal-weighted across stocks, whatever the predictor's own weighting.

rm(list = ls())

source("0_Environment.R")
source("helpers/trading_activity.R")

trait_columns <- c("log_var", "log_vol", "log_dolvol", "si")

cz_signal_path <- "../Data/Raw/CZSignals.parquet"
mined_activity_path <- paste0(
  "../Data/Processed/", globalSettings$universe$dataVersion, " TradingActivity.RDS"
)
require_files(
  c("../Data/Processed/raw_dm_benchmarks.RDS",
    "../Data/Processed/matched_uncorr_pairs.RDS",
    mined_activity_path, "../Data/Raw/crspm.RData", cz_signal_path),
  "trading-activity"
)

benchmark <- readRDS("../Data/Processed/raw_dm_benchmarks.RDS")
matched_pairs <- readRDS("../Data/Processed/matched_uncorr_pairs.RDS")
stopifnot(identical(
  matched_pair_fingerprint(matched_pairs),
  benchmark$metadata$matched$pair_fingerprint_sha256
))

# One row per predictor-month of the matched benchmark panel, so the trading
# activity sample is a subset of the sample behind the return regressions.
panel <- as.data.table(benchmark$matched)[
  , .(pubname, eventDate, calendarDate, sampstart, sampend, pubdate)
]
panel[, yyyymm := yearmon_to_yyyymm(calendarDate)]
pubnames <- sort(unique(panel$pubname))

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
# discrete or thinly covered signal puts a handful of stocks in a leg.
min_stocks_per_leg <- globalSettings$benchmark$gates$minNumStocks / 2

published_activity <- rbindlist(lapply(pubnames, function(pubname) {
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
    min_stocks_per_leg = min_stocks_per_leg
  )
  out[, pubname := pubname]
}))
cat(
  "Published predictors with decile legs:", uniqueN(published_activity$pubname),
  "of", length(pubnames), "\n  without:",
  paste(setdiff(pubnames, published_activity$pubname), collapse = ", "), "\n"
)

# Matched data-mined signals -------------------------------------------------
# Average across each predictor's matched signals, as the return benchmark
# does. A pair with sign = -1 trades the mined signal upside down, which swaps
# its legs: that flips the short-minus-long short interest and leaves the
# either-leg averages unchanged.

mined_activity <- readRDS(mined_activity_path)[signalid %in% matched_pairs$matched_name]
matched_activity <- merge(
  matched_pairs[, .(pubname, signalid = as.integer(matched_name), sign)],
  mined_activity,
  by = "signalid",
  allow.cartesian = TRUE
)
matched_activity[, si := sign * si]
matched_activity <- matched_activity[, c(
  lapply(.SD, function(v) mean(v, na.rm = TRUE)),
  list(n_dm_available = .N)
), by = .(pubname, yyyymm), .SDcols = trait_columns]

# Panel ----------------------------------------------------------------------

setnames(
  published_activity,
  c(trait_columns, "nstock_long", "nstock_short"),
  c(paste0(trait_columns, "_pub"), "nstock_long_pub", "nstock_short_pub")
)
setnames(matched_activity, trait_columns, paste0(trait_columns, "_dm"))
panel <- merge(panel, published_activity, by = c("pubname", "yyyymm"), all.x = TRUE)
panel <- merge(panel, matched_activity, by = c("pubname", "yyyymm"), all.x = TRUE)
# Means over all-missing values are NaN.
for (column in names(panel)) {
  if (is.double(panel[[column]])) {
    set(panel, which(is.nan(panel[[column]])), column, NA_real_)
  }
}
panel[, yyyymm := NULL]
setorder(panel, pubname, calendarDate)

saveRDS(
  list(
    metadata = list(
      pair_fingerprint_sha256 = benchmark$metadata$matched$pair_fingerprint_sha256,
      portnum = globalSettings$universe$portnum,
      published_min_stocks_per_leg = min_stocks_per_leg,
      definitions = c(
        log_var = "log of the mean squared monthly return across stocks in either leg",
        log_vol = "log of mean shares traded (CRSP native unit) across stocks in either leg",
        log_dolvol = "log of mean shares traded times price across stocks in either leg",
        si = "100 x (mean short interest ratio in the short leg minus the long leg)"
      )
    ),
    panel = panel
  ),
  "../Data/Processed/trading_activity_panel.RDS"
)
cat(
  "Wrote trading_activity_panel.RDS with", nrow(panel), "predictor-months;",
  panel[!is.na(log_vol_pub) & !is.na(log_vol_dm), uniqueN(pubname)],
  "predictors have both published and mined trading volume\n"
)
