# Alternative measures of the trading-activity traits in the MP Table VI
# replication (SA16), to see which, if any, reproduces MP's signs and sizes.
# Same predictors, `mp` legs (paper filter, extreme quintiles), timing and
# regression as 2f and SA16; only how the leg's traits are summarized changes.
#
# Measures, for variance (squared monthly return), trading volume (shares
# traded), dollar volume (shares traded times price) and, for ranks only,
# turnover (shares traded over shares outstanding):
#   log_mean   log of the mean across the stocks in either leg (the baseline,
#              helpers/trading_activity.R; must reproduce SA16)
#   mean_log   mean of the log across the stocks in either leg (stocks with a
#              zero value are left out)
#   rank       mean of the stocks' percentile ranks, ranked each month across
#              all CRSP stocks with the trait (MP: "We perform monthly ranks
#              based on turnover, dollar value of trading volume, and stock
#              return variance")
#   rank_scaled  rank divided by the predictor's mean rank over its original
#              sample period, the measure of MP's May 2013 working paper
#              (Table 6: "Each monthly average is scaled by the mean of the
#              monthly averages during the characteristic's original sample
#              period")
# Timing:
#   holding    traits of the month the portfolio is held (the baseline)
#   formation  traits of the month the signal is observed, one month earlier
#
# How to run: from code/, Rscript Appendices/SA17_TradingActivityMPTraitVariants.R
#             (about 10 minutes)
# Inputs:  ../Data/Processed/MPStyleTradingActivity.RDS (2f, for the predictor
#          settings and the baseline check), ../Data/Raw/{crspm.RData,
#          CZSignals.parquet}
# Outputs: ../Data/Processed/trading_activity_mp_trait_variants.csv (one row per
#          measure, timing, outcome and clustering)

rm(list = ls())
source("0_Environment.R")
source("helpers/trading_activity.R")

input_path <- "../Data/Processed/MPStyleTradingActivity.RDS"
cz_signal_path <- "../Data/Raw/CZSignals.parquet"
require_files(c(input_path, cz_signal_path, "../Data/Raw/crspm.RData"),
              "MP trait variants", "Run 2f_MPStyleTradingActivity.R first.")
built <- readRDS(input_path)
settings <- built$settings
min_stocks_per_leg <- built$metadata$min_stocks_per_leg
mp_quantile <- built$metadata$mp_quantile
mp_sample_end <- as.yearmon("Dec 2013")

# Stock-month traits in every measure ------------------------------------------

crsp <- as.data.table(readRDS("../Data/Raw/crspm.RData"))[, .(
  permno = as.integer(permno),
  yyyymm = yearmon_to_yyyymm(yearm),
  ret, prc, exchcd, shrcd, me,
  vol = fifelse(vol < 0, NA_real_, as.numeric(vol)),
  shrout = as.numeric(shrout)
)]
crsp[, me_nyse20 := quantile(me[exchcd == 1], 0.2, na.rm = TRUE), by = yyyymm]

positive <- function(v) fifelse(is.finite(v) & v > 0, v, NA_real_)
pct_rank <- function(v) {
  out <- rep(NA_real_, length(v))
  ok <- !is.na(v)
  out[ok] <- data.table::frank(v[ok], ties.method = "average") / sum(ok)
  out
}
traits <- crsp[, .(
  permno, yyyymm,
  var = (ret / 100)^2,
  vol,
  dolvol = vol * abs(prc),
  turn = vol / shrout
)]
traits[, `:=`(
  lvar = log(positive(var)), lvol = log(positive(vol)), ldolvol = log(positive(dolvol))
)]
traits[, `:=`(
  rvar = pct_rank(var), rvol = pct_rank(vol), rdolvol = pct_rank(dolvol),
  rturn = pct_rank(turn)
), by = yyyymm]
trait_cols <- c("var", "vol", "dolvol", "lvar", "lvol", "ldolvol",
                "rvar", "rvol", "rdolvol", "rturn")
setkey(traits, permno, yyyymm)

# Formation-month traits, keyed by the holding month they precede.
traits_formation <- copy(traits)
traits_formation[, yyyymm := next_yyyymm(yyyymm)]
setnames(traits_formation, trait_cols, paste0(trait_cols, "_f"))
setkey(traits_formation, permno, yyyymm)

stock_info <- crsp[, .(permno, yyyymm, prc, exchcd, shrcd, me, me_nyse20)]
setkey(stock_info, permno, yyyymm)
holding_ret <- crsp[, .(permno, yyyymm, ret)]
setkey(holding_ret, permno, yyyymm)
crsp_signals <- crsp[, .(
  permno, yyyymm, Price = -log(abs(prc)), Size = -log(me), STreversal = -ret
)]
cz_signal_names <- names(arrow::open_dataset(cz_signal_path))
rm(crsp)

# One predictor's stocks: signal and stock information of month t, return and
# traits of the holding month t + 1, and traits of month t (as 2f's panel).
signal_panel <- function(pubname) {
  if (pubname %in% cz_signal_names) {
    x <- setDT(arrow::read_parquet(
      cz_signal_path, col_select = c("permno", "yyyymm", all_of(pubname))
    ))
    setnames(x, pubname, "signal")
    x[, `:=`(permno = as.integer(permno), yyyymm = as.integer(yyyymm))]
  } else {
    x <- crsp_signals[, .(permno, yyyymm, signal = get(pubname))]
  }
  x <- stock_info[x[is.finite(signal)], on = .(permno, yyyymm)]
  x[, yyyymm := next_yyyymm(yyyymm)]
  x <- holding_ret[x, on = .(permno, yyyymm), nomatch = 0L]
  x <- traits[x, on = .(permno, yyyymm)]
  traits_formation[x, on = .(permno, yyyymm)]
}

log_positive <- function(v) {
  v[!is.finite(v) | v <= 0] <- NA_real_
  log(v)
}
summarize_legs <- function(legs) {
  m <- function(v) mean(v, na.rm = TRUE)
  out <- legs[, .(
    log_mean.holding.var = log_positive(m(var)),
    log_mean.holding.vol = log_positive(m(vol)),
    log_mean.holding.dolvol = log_positive(m(dolvol)),
    mean_log.holding.var = m(lvar),
    mean_log.holding.vol = m(lvol),
    mean_log.holding.dolvol = m(ldolvol),
    rank.holding.var = m(rvar),
    rank.holding.vol = m(rvol),
    rank.holding.dolvol = m(rdolvol),
    rank.holding.turn = m(rturn),
    log_mean.formation.var = log_positive(m(var_f)),
    log_mean.formation.vol = log_positive(m(vol_f)),
    log_mean.formation.dolvol = log_positive(m(dolvol_f)),
    rank.formation.var = m(rvar_f),
    rank.formation.vol = m(rvol_f),
    rank.formation.dolvol = m(rdolvol_f),
    rank.formation.turn = m(rturn_f),
    nstock_long = sum(leg == "long"), nstock_short = sum(leg == "short")
  ), by = yyyymm]
  out[nstock_long >= min_stocks_per_leg & nstock_short >= min_stocks_per_leg]
}

activity <- rbindlist(lapply(seq_len(nrow(settings)), function(i) {
  s <- settings[i]
  if (i %% 10 == 0) cat("predictor", i, "of", nrow(settings), "\n")
  x <- signal_panel(s$pubname)
  universe <- if (s$filter == "") x else x[which(eval(parse(text = s$filter), envir = x))]
  legs <- if (s$discrete) {
    assign_extreme_legs(universe, discrete = TRUE)
  } else {
    assign_quantile_legs(universe, mp_quantile)
  }
  out <- summarize_legs(legs)
  if (nrow(out)) out[, pubname := s$pubname]
  out
}))
for (j in names(activity)) {
  if (is.numeric(activity[[j]])) set(activity, which(is.nan(activity[[j]])), j, NA_real_)
}

# The baseline must reproduce 2f's mp-rule outcomes.
check <- merge(
  activity[, .(pubname, yyyymm, a = log_mean.holding.vol, b = log_mean.holding.var)],
  built$activity[leg_rule == "mp", .(pubname, yyyymm, log_vol, log_var)],
  by = c("pubname", "yyyymm")
)
stopifnot(
  nrow(check) == nrow(built$activity[leg_rule == "mp"]),
  isTRUE(all.equal(check$a, check$log_vol)), isTRUE(all.equal(check$b, check$log_var))
)

# MP's regression (SA16) on every measure -------------------------------------

panel <- merge(activity, settings[, .(pubname, sampstart, sampend, pubdate)], by = "pubname")
panel[, calendarDate := as.yearmon(as.character(yyyymm), "%Y%m")]
panel <- panel[calendarDate >= sampstart & calendarDate <= mp_sample_end]
# Working-paper scaling: each predictor's rank divided by its in-sample mean.
rank_cols <- grep("^rank\\.", names(panel), value = TRUE)
for (rc in rank_cols) {
  sc <- sub("^rank\\.", "rank_scaled.", rc)
  panel[, (sc) := get(rc) / mean(get(rc)[calendarDate <= sampend], na.rm = TRUE),
        by = pubname]
}
panel[, `:=`(
  PostSample = as.numeric(calendarDate > sampend & calendarDate <= pubdate),
  PostPub = as.numeric(calendarDate > pubdate)
)]

fit_mp <- function(y, cluster) {
  data <- panel[!is.na(get(y))]
  data[, yy := get(y)]
  cl <- if (cluster == "month") ~calendarDate else ~pubname + calendarDate
  fit <- fixest::feols(yy ~ PostSample + PostPub | pubname + calendarDate,
                       data = data, cluster = cl, notes = FALSE)
  b <- stats::coef(fit)
  v <- stats::vcov(fit)
  diff_se <- sqrt(v[1, 1] + v[2, 2] - 2 * v[1, 2])
  data.table(
    post_sample = b[["PostSample"]], post_sample_se = sqrt(v[1, 1]),
    post_pub = b[["PostPub"]], post_pub_se = sqrt(v[2, 2]),
    p_s_equals_p = 2 * stats::pnorm(-abs(b[["PostSample"]] - b[["PostPub"]]) / diff_se),
    observations = stats::nobs(fit), signals = uniqueN(data$pubname)
  )
}

measures <- c(grep("\\.", setdiff(names(activity), c("pubname", "yyyymm")), value = TRUE),
              grep("^rank_scaled\\.", names(panel), value = TRUE))
results <- rbindlist(lapply(measures, function(y) {
  parts <- strsplit(y, ".", fixed = TRUE)[[1]]
  rbindlist(lapply(c("month", "predictor_and_month"), function(cl) {
    cbind(data.table(measure = parts[1], timing = parts[2], trait = parts[3], cluster = cl),
          fit_mp(y, cl))
  }))
}))
fwrite(results, "../Data/Processed/trading_activity_mp_trait_variants.csv")

print(results[cluster == "month", .(
  measure, timing, trait,
  S = round(post_sample, 3), S_se = round(post_sample_se, 3),
  P = round(post_pub, 3), P_se = round(post_pub_se, 3),
  pSP = round(p_s_equals_p, 3), obs = observations
)])
