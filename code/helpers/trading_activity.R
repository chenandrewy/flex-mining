# Trading activity of the stocks in a predictor's long and short legs,
# following McLean and Pontiff (2016, Table VI).
#
# How to run: source this file from an R script (needs data.table and zoo).
# Consumers: 3f_PrepTradingActivity.R
#
# Months are handled as integer yyyymm inside these helpers so that joins never
# depend on floating-point yearmon values.

yearmon_to_yyyymm <- function(x) {
  m <- round(as.numeric(x) * 12)
  as.integer((m %/% 12) * 100 + m %% 12 + 1)
}

yyyymm_to_yearmon <- function(x) {
  zoo::as.yearmon(x %/% 100 + (x %% 100 - 1) / 12)
}

next_yyyymm <- function(x) {
  as.integer(ifelse(x %% 100 == 12, x + 89L, x + 1L))
}

# Stock-month trading-activity traits.
#
#' @param crsp_path CRSP monthly file written by 1_Download_and_Clean.R.
#' @param cz_signal_path Chen-Zimmermann firm-level signed-predictor parquet,
#'   the source of short interest.
#' @return data.table keyed by permno, yyyymm with
#'   ret       monthly return in percent (no delisting adjustment)
#'   var       squared monthly return (return as a fraction)
#'   vol       shares traded, in CRSP's native unit. The legacy msf file reports
#'             hundreds of shares and the CIZ file shares (see
#'             docs/journal/1119a_plan_crsp-ciz-migration.md). The regressions
#'             use logs with fixed effects, so a constant unit does not matter,
#'             but one crspm.RData vintage must never mix the two.
#'   dolvol    vol times the absolute month-end price
#'   shortint  shares shorted over shares outstanding (missing if above one)
load_stock_traits <- function(crsp_path, cz_signal_path) {
  crsp <- data.table::as.data.table(readRDS(crsp_path))[
    , .(permno, yearm, ret, vol, prc)
  ]
  crsp[, yyyymm := yearmon_to_yyyymm(yearm)]
  stopifnot(!anyDuplicated(crsp, by = c("permno", "yyyymm")))

  traits <- crsp[, .(
    permno,
    yyyymm,
    ret,
    var = (ret / 100)^2,
    # CRSP codes missing volume as a negative number in some vintages.
    vol = data.table::fifelse(vol < 0, NA_real_, as.numeric(vol))
  )]
  traits[, dolvol := vol * abs(crsp$prc)]

  # The Chen-Zimmermann file stores every predictor signed so that a high value
  # predicts a high return, and it divides shares shorted by shares outstanding
  # in millions. ShortInterest is therefore -1e6 times the short interest
  # ratio.
  short_interest <- data.table::as.data.table(
    arrow::open_dataset(cz_signal_path) |>
      dplyr::select(permno, yyyymm, ShortInterest) |>
      dplyr::filter(!is.na(ShortInterest)) |>
      dplyr::collect()
  )
  short_interest[, shortint := -ShortInterest / 1e6]
  # A typical stock has between 0.01% and 20% of its shares sold short; anything
  # else means the sign or the scale of the source column has changed.
  if (short_interest[
    , any(shortint < 0) || median(shortint) < 1e-4 || median(shortint) > 0.2
  ]) {
    stop(
      "ShortInterest in ", cz_signal_path, " is not -1e6 times a ratio of ",
      "shares shorted to shares outstanding; check the signal's sign and scale."
    )
  }
  # Ratios above one (0.02% of observations, some in the hundreds) are data
  # errors that would dominate a decile mean.
  short_interest[shortint > 1, shortint := NA_real_]
  short_interest[, `:=`(
    permno = as.integer(permno), yyyymm = as.integer(yyyymm)
  )]
  traits[, permno := as.integer(permno)]
  traits <- merge(
    traits,
    short_interest[, .(permno, yyyymm, shortint)],
    by = c("permno", "yyyymm"),
    all.x = TRUE
  )
  data.table::setkey(traits, permno, yyyymm)
  traits[]
}

# Assign stocks to the extreme portfolios of a signal, month by month.
#
# This is the ranking rule of signal_to_ports() in 2a_CompustatToLongshort.R
# (SAS proc rank with ties = min), kept at the stock level instead of being
# collapsed into a long-short return.
#
#' @param dt data.table with permno, yyyymm (the holding month), signal, and
#'   ret (the holding-month return; stocks without one are not ranked).
#' @return data.table with permno, yyyymm, port ("long" or "short"), leg_ret.
assign_extreme_legs <- function(dt, portnum = 10L) {
  x <- dt[!is.na(signal) & !is.na(ret) & is.finite(signal)]
  x[, group := floor(
    data.table::frank(signal, ties.method = "min") * portnum / (.N + 1)
  ) + 1, by = yyyymm]
  x <- x[group == 1 | group == portnum]
  x[, .(
    permno = as.integer(permno),
    yyyymm,
    port = data.table::fifelse(group == portnum, "long", "short"),
    leg_ret = ret
  )]
}

# Collapse the legs of one signal into monthly trading-activity measures.
#
#' @param legs Output of assign_extreme_legs().
#' @param traits Output of load_stock_traits().
#' @param min_stocks_per_leg Months with fewer stocks in either leg are dropped.
#' @return data.table with one row per month in which both legs hold stocks:
#'   log_var, log_vol, log_dolvol  log of the equal-weighted mean across the
#'                                 stocks in either leg
#'   si          100 x (mean short interest in the short leg minus the mean in
#'               the long leg)
#'   ret_ls      equal-weighted long-minus-short return (percent)
#'   nstock_long, nstock_short
#'   NULL if the signal never fills both legs in the same month.
aggregate_leg_traits <- function(legs, traits, min_stocks_per_leg = 1L) {
  if (nrow(legs) == 0L) return(NULL)
  x <- traits[legs, on = .(permno, yyyymm)]

  log_positive <- function(v) {
    v[!is.finite(v) | v <= 0] <- NA_real_
    log(v)
  }
  either_leg <- x[, .(
    log_var = log_positive(mean(var, na.rm = TRUE)),
    log_vol = log_positive(mean(vol, na.rm = TRUE)),
    log_dolvol = log_positive(mean(dolvol, na.rm = TRUE))
  ), by = yyyymm]

  by_leg <- x[, .(
    shortint = mean(shortint, na.rm = TRUE),
    ret = mean(leg_ret),
    nstock = .N
  ), by = .(yyyymm, port)]
  long <- by_leg[port == "long"]
  short <- by_leg[port == "short"]
  both <- merge(long, short, by = "yyyymm", suffixes = c("_long", "_short"))
  both <- both[
    nstock_long >= min_stocks_per_leg & nstock_short >= min_stocks_per_leg
  ]
  if (nrow(both) == 0L) return(NULL)
  both <- both[, .(
    yyyymm,
    si = 100 * (shortint_short - shortint_long),
    ret_ls = ret_long - ret_short,
    nstock_long,
    nstock_short
  )]
  both[is.nan(si), si := NA_real_]

  out <- merge(either_leg, both, by = "yyyymm")
  data.table::setorder(out, yyyymm)
  out[]
}
