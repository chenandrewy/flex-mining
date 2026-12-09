# Trading activity of the stocks in the extreme portfolios of McLean and
# Pontiff's (2016) predictors, built from the Chen-Zimmermann (CZ) signals as
# closely as possible to MP's Table VI.
#
# Predictors: MP's list as mapped to CZ in CZ's Comparison_to_MetaReplications.csv
#   (metastudy "MP"), with CZ's renames. All mapped predictors are kept,
#   whatever their returns (no CZ selection rule). Predictors without a CZ
#   firm-level signal (MP's mergers and seasoned equity offerings; the CZ
#   placebos DivYield, AssetTurnover, PM, ChPM, ZScore) drop out and are listed.
# Leg rules:
#   mp        MP: each original paper's stock filter (from CZ's SignalDoc.csv),
#             extreme quintiles on all-stock breakpoints; discrete signals the
#             highest value against the lowest
#   original  the stricter CZ rule of 2d: the paper's filter, the paper's
#             long-short quantile and NYSE breakpoints where the paper used them
# Timing, traits and minimum leg size as 2d: the signal of month t forms the
# portfolio held in month t + 1; at least minNumStocks / 2 stocks per leg.
#
# How to run: from code/, Rscript 2f_MPStyleTradingActivity.R (~10 min).
# Inputs:  ../Data/Raw/{crspm.RData,CZSignals.parquet,SignalDoc.csv,
#          PredictorPortsFull.csv},
#          ../Data/Raw/TimeFERobustness/opensourceap/Comparison_to_MetaReplications.csv
# Outputs: ../Data/Processed/MPStyleTradingActivity.RDS, a list with
#   activity    one row per predictor, leg rule and month (2d's layout)
#   settings    MP name, CZ name, dates, filter and portfolio settings
#   validation  rebuilt long-short return against the CZ original-paper portfolio
#   dropped     MP predictors without a CZ signal

rm(list = ls())

source("0_Environment.R")
source("helpers/trading_activity.R")

cz_signal_path <- "../Data/Raw/CZSignals.parquet"
meta_path <- "../Data/Raw/TimeFERobustness/opensourceap/Comparison_to_MetaReplications.csv"
require_files(
  c("../Data/Raw/crspm.RData", cz_signal_path, "../Data/Raw/SignalDoc.csv",
    "../Data/Raw/PredictorPortsFull.csv", meta_path),
  "MP-style trading-activity"
)

min_stocks_per_leg <- globalSettings$benchmark$gates$minNumStocks / 2
mp_quantile <- 0.2

# MP's predictors in CZ names ---------------------------------------------------

# CZ's renames since the comparison file was written (as in
# Appendices/TimeFERobustness/estimate.R).
cz_renames <- c(
  IdioRisk = "IdioVol3F", zerotrade = "zerotrade6M",
  zerotradeAlt1 = "zerotrade1M", zerotradeAlt12 = "zerotrade12M"
)
mp_list <- fread(meta_path, encoding = "UTF-8")[metastudy == "MP", .(
  mp_name = theirname,
  pubname = fifelse(ourname %in% names(cz_renames), unname(cz_renames[ourname]), ourname)
)]
stopifnot(nrow(mp_list) == 97L)

doc <- fread("../Data/Raw/SignalDoc.csv")
cz_signal_names <- names(arrow::open_dataset(cz_signal_path))
crsp_signal_names <- c("Price", "Size", "STreversal")
mp_list[, available := pubname %in% doc$Acronym &
          pubname %in% c(cz_signal_names, crsp_signal_names)]
dropped <- mp_list[available == FALSE]
mp_list <- mp_list[available == TRUE]
stopifnot(!anyDuplicated(mp_list$pubname))

# Dates as in 1_Download_and_Clean.R, including its AgeIPO correction.
settings <- doc[Acronym %in% mp_list$pubname, .(
  pubname = Acronym,
  discrete = `Cat.Form` == "discrete",
  quantile = fifelse(is.na(`LS Quantile`), mp_quantile, `LS Quantile`),
  nyse_breakpoints = !is.na(`Quantile Filter`) & `Quantile Filter` == "NYSE",
  filter = fifelse(is.na(Filter), "", Filter),
  sampstart = as.yearmon(paste0(SampleStartYear, "-07")),
  sampend = as.yearmon(paste0(SampleEndYear, "-12")),
  pubdate = as.yearmon(paste0(Year, "-12"))
)]
settings[pubname == "AgeIPO", `:=`(
  sampstart = as.yearmon("Jul 1975"), sampend = as.yearmon("Dec 1987")
)]
settings[, filter := vapply(
  strsplit(filter, ",(?![^()]*\\))", perl = TRUE),
  function(conditions) paste(trimws(conditions), collapse = " & "),
  character(1)
)]
settings <- merge(mp_list[, .(pubname, mp_name)], settings, by = "pubname")
setorder(settings, pubname)
cat("MP predictors with a CZ signal:", nrow(settings), "of 97\n")
cat("Dropped:", paste(dropped$mp_name, collapse = "; "), "\n")

# Stock-level data (as 2d) ------------------------------------------------------

traits <- load_stock_traits()
crsp <- as.data.table(readRDS("../Data/Raw/crspm.RData"))[, .(
  permno = as.integer(permno),
  yyyymm = yearmon_to_yyyymm(yearm),
  prc, exchcd, shrcd, me, ret
)]
crsp[, me_nyse20 := quantile(me[exchcd == 1], 0.2, na.rm = TRUE), by = yyyymm]
stock_info <- crsp[, .(permno, yyyymm, prc, exchcd, shrcd, me, me_nyse20)]
setkey(stock_info, permno, yyyymm)
crsp_signals <- crsp[, .(
  permno, yyyymm, Price = -log(abs(prc)), Size = -log(me), STreversal = -ret
)]
rm(crsp)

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
  traits[x, on = .(permno, yyyymm), nomatch = 0L]
}

original <- fread("../Data/Raw/PredictorPortsFull.csv")[
  port == "LS" & signalname %in% settings$pubname & !is.na(ret),
  .(pubname = signalname, yyyymm = yearmon_to_yyyymm(as.yearmon(date)),
    ret_original = ret)
]

# Legs, trading activity, validation --------------------------------------------

build_predictor <- function(s) {
  x <- signal_panel(s$pubname)
  universe <- if (s$filter == "") x else x[which(eval(parse(text = s$filter), envir = x))]
  legs <- list(
    mp = if (s$discrete) {
      assign_extreme_legs(universe, discrete = TRUE)
    } else {
      assign_quantile_legs(universe, mp_quantile)
    },
    original = if (s$discrete) {
      assign_extreme_legs(universe, discrete = TRUE)
    } else {
      assign_quantile_legs(universe, s$quantile, s$nyse_breakpoints)
    }
  )
  activity <- rbindlist(lapply(
    legs, aggregate_legs, min_stocks_per_leg = min_stocks_per_leg
  ), idcol = "leg_rule")

  # Equal-weighted rebuilt long-short return against the original-paper
  # portfolio (which uses the paper's own weights): a sanity check only.
  validation <- rbindlist(lapply(legs, function(l) {
    if (nrow(l) == 0L) return(NULL)
    m <- merge(
      l[, .(ret_rebuilt = mean(ret[leg == "long"]) - mean(ret[leg == "short"])),
        by = yyyymm][is.finite(ret_rebuilt)],
      original[pubname == s$pubname], by = "yyyymm"
    )
    if (nrow(m) < 24L) return(NULL)
    m[, .(months = .N, cor_with_original = cor(ret_rebuilt, ret_original))]
  }), idcol = "leg_rule")

  add_name <- function(dt) if (nrow(dt) > 0L) dt[, pubname := s$pubname]
  list(activity = add_name(activity), validation = add_name(validation))
}

built <- lapply(seq_len(nrow(settings)), function(i) {
  if (i %% 10 == 0) cat("predictor", i, "of", nrow(settings), "\n")
  build_predictor(settings[i])
})
activity <- rbindlist(lapply(built, `[[`, "activity"))
validation <- rbindlist(lapply(built, `[[`, "validation"), fill = TRUE)
setcolorder(activity, c("pubname", "leg_rule", "yyyymm"))
setcolorder(validation, c("pubname", "leg_rule"))

saveRDS(
  list(
    activity = activity, settings = settings, validation = validation,
    dropped = dropped,
    metadata = list(
      min_stocks_per_leg = min_stocks_per_leg, mp_quantile = mp_quantile,
      rebalancing = "monthly for every predictor"
    )
  ),
  "../Data/Processed/MPStyleTradingActivity.RDS"
)

print(merge(
  activity[, .(predictors_with_legs = uniqueN(pubname)), by = leg_rule],
  validation[, .(median_cor = median(cor_with_original),
                 share_cor_above_0.9 = mean(cor_with_original > 0.9)), by = leg_rule],
  by = "leg_rule"
))
