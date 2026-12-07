# Trading activity of the stocks in a predictor's long and short legs,
# following McLean and Pontiff (2016, Table VI).
#
# How to run: source this file from an R script (needs data.table and zoo).
# Consumers: 2a_CompustatToLongshort.R (mined signals)
#            3f_PrepTradingActivity.R  (published predictors)
#
# Months are integer yyyymm here so that joins never depend on floating-point
# yearmon values.

# The outcomes the helpers below compute, in table order.
#   label    column or panel title in the tables
#   time_fe  baseline fixed effects. As in McLean and Pontiff, the outcomes
#            that average over both legs trend upward over the sample and get
#            time fixed effects; a difference between the two legs of the same
#            cross-section does not.
#   signed   TRUE for a difference between the legs. It changes sign when a
#            mined signal is traded upside down, which swaps its legs.
trading_activity_outcomes <- list(
  log_var = list(
    label = "Variance", time_fe = TRUE, signed = FALSE,
    definition = "log of the mean squared monthly return across stocks in either leg"
  ),
  log_vol = list(
    label = "Trading Volume", time_fe = TRUE, signed = FALSE,
    definition = "log of mean shares traded (CRSP native unit) across stocks in either leg"
  ),
  log_dolvol = list(
    label = "Dollar Volume", time_fe = TRUE, signed = FALSE,
    definition = "log of mean shares traded times price across stocks in either leg"
  ),
  vol_ls = list(
    label = "Long $-$ Short Trading Volume", time_fe = FALSE, signed = TRUE,
    definition = "log of mean shares traded in the long leg minus the same in the short leg"
  ),
  si = list(
    label = "Short $-$ Long Short Interest", time_fe = FALSE, signed = TRUE,
    definition = "100 x (mean short interest ratio in the short leg minus the long leg)"
  )
)

yearmon_to_yyyymm <- function(x) {
  m <- round(as.numeric(x) * 12)
  as.integer((m %/% 12) * 100 + m %% 12 + 1)
}

next_yyyymm <- function(x) {
  as.integer(ifelse(x %% 100 == 12, x + 89L, x + 1L))
}

# Stock-month trading-activity traits.
#
#' @param crsp_path CRSP monthly file written by 1_Download_and_Clean.R.
#' @param cz_signal_path Chen-Zimmermann firm-level signed signals written by
#'   1_Download_and_Clean.R, the source of short interest.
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
load_stock_traits <- function(crsp_path = "../Data/Raw/crspm.RData",
                              cz_signal_path = "../Data/Raw/CZSignals.parquet") {
  traits <- data.table::as.data.table(readRDS(crsp_path))[, .(
    permno = as.integer(permno),
    yyyymm = yearmon_to_yyyymm(yearm),
    ret,
    var = (ret / 100)^2,
    # CRSP codes missing volume as a negative number in some vintages.
    vol = data.table::fifelse(vol < 0, NA_real_, as.numeric(vol)),
    prc
  )]
  stopifnot(!anyDuplicated(traits, by = c("permno", "yyyymm")))
  traits[, dolvol := vol * abs(prc)]
  traits[, prc := NULL]

  # The Chen-Zimmermann file stores every predictor signed so that a high value
  # predicts a high return, and it divides shares shorted by shares outstanding
  # in millions. ShortInterest is therefore -1e6 times the short interest
  # ratio.
  short_interest <- data.table::setDT(arrow::read_parquet(
    cz_signal_path, col_select = c("permno", "yyyymm", "ShortInterest")
  ))
  short_interest <- short_interest[!is.na(ShortInterest), .(
    permno = as.integer(permno),
    yyyymm = as.integer(yyyymm),
    shortint = -ShortInterest / 1e6
  )]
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
  # Ratios above one (around 100 obs out of 1.5m) are data
  # errors that would dominate a decile mean.
  short_interest[shortint > 1, shortint := NA_real_]

  traits <- merge(traits, short_interest, by = c("permno", "yyyymm"), all.x = TRUE)
  data.table::setkey(traits, permno, yyyymm)
  traits[]
}

# Monthly trading activity of the stocks in a signal's extreme portfolios.
#
# Stocks are ranked with the rule of signal_to_ports() in
# 2a_CompustatToLongshort.R (SAS proc rank with ties = min): the top group is
# the long leg and the bottom group the short leg. A discrete signal has too
# few distinct values for that rule, so its long leg is the stocks with the
# month's highest signal value and its short leg those with the lowest.
#
#' @param dt data.table with one row per stock and holding month: yyyymm,
#'   signal, ret (stocks without a holding-month return are not ranked), and
#'   the traits var, vol, dolvol, shortint.
#' @param discrete TRUE for signals with a few distinct values.
#' @param min_stocks_per_leg Months with fewer stocks in either leg are dropped.
#' @return data.table with one row per month in which both legs hold stocks:
#'   the outcomes in trading_activity_outcomes (equal-weighted means across
#'   stocks), nstock_long, and nstock_short.
leg_trading_activity <- function(dt, portnum = 10L, discrete = FALSE,
                                 min_stocks_per_leg = 1L) {
  x <- dt[!is.na(signal) & !is.na(ret) & is.finite(signal)]
  if (discrete) {
    x[, `:=`(top = max(signal), bottom = min(signal)), by = yyyymm]
    x[, group := data.table::fcase(
      top == bottom, NA_real_,
      signal == top, as.numeric(portnum),
      signal == bottom, 1
    )]
  } else {
    x[, group := floor(
      data.table::frank(signal, ties.method = "min") * portnum / (.N + 1)
    ) + 1, by = yyyymm]
  }
  x <- x[group == 1 | group == portnum]

  log_positive <- function(v) {
    v[!is.finite(v) | v <= 0] <- NA_real_
    log(v)
  }
  out <- x[, .(
    log_var = log_positive(mean(var, na.rm = TRUE)),
    log_vol = log_positive(mean(vol, na.rm = TRUE)),
    log_dolvol = log_positive(mean(dolvol, na.rm = TRUE)),
    vol_ls = log_positive(mean(vol[group == portnum], na.rm = TRUE)) -
      log_positive(mean(vol[group == 1], na.rm = TRUE)),
    si = 100 * (
      mean(shortint[group == 1], na.rm = TRUE) -
        mean(shortint[group == portnum], na.rm = TRUE)
    ),
    nstock_long = sum(group == portnum),
    nstock_short = sum(group == 1)
  ), by = yyyymm]
  out[is.nan(si), si := NA_real_]
  out <- out[
    nstock_long >= min_stocks_per_leg & nstock_short >= min_stocks_per_leg
  ]
  data.table::setorder(out, yyyymm)
  out[]
}
