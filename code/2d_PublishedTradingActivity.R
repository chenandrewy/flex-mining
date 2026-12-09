# Trading activity of the stocks in the published predictors' extreme
# portfolios (the counterpart of the mined signals' TradingActivity.RDS from
# 2a), under three ways to form the legs:
#   deciles     extreme deciles for every predictor, the rule of the mined
#               signals. Most discrete predictors cannot fill both deciles.
#   categories  extreme deciles for continuous predictors; for discrete ones
#               the stocks with the highest signal value against the lowest.
#   original    the original paper's portfolio settings from the
#               Chen-Zimmermann signal documentation: its stock filter (price,
#               exchange, share code, size), its long-short quantile
#               (quintiles where none is recorded), and NYSE breakpoints where
#               the paper uses them. Discrete predictors as in `categories`,
#               within the filtered universe.
# All three rebalance monthly: the signal observed in month t forms the
# portfolio held in month t + 1. The papers' rebalancing months and holding
# periods are deliberately not imposed.
#
# How to run: through 2_DataMining.R or on its own, from code/ (about 15 min).
# Inputs:  ../Data/Raw/{crspm.RData,CZSignals.parquet,SignalDoc.csv,
#          PredictorPortsFull.csv} and ../Data/Processed/czsum_allpredictors.RDS
#          (1_Download_and_Clean.R)
# Outputs: ../Data/Processed/PublishedTradingActivity.RDS, a list with
#   activity    one row per predictor, leg rule and month
#   settings    the portfolio settings used for each predictor
#   validation  how close each rebuilt portfolio is to the original-paper
#               portfolio in PredictorPortsFull.csv

rm(list = ls())

source("0_Environment.R")
source("helpers/trading_activity.R")

cz_signal_path <- "../Data/Raw/CZSignals.parquet"
require_files(
  c("../Data/Raw/crspm.RData", cz_signal_path, "../Data/Raw/SignalDoc.csv",
    "../Data/Raw/PredictorPortsFull.csv",
    "../Data/Processed/czsum_allpredictors.RDS"),
  "published trading-activity", "Run 1_Download_and_Clean.R first."
)

# The mined signals pass the common gate of at least minNumStocks / 2 stocks in
# each leg in every in-sample month (apply_common_gates). Published signals are
# held to the same number month by month.
min_stocks_per_leg <- globalSettings$benchmark$gates$minNumStocks / 2
default_quantile <- 0.2

# Predictors and their portfolio settings -------------------------------------

inclSignals <- restrictInclSignals(
  restrictType = globalSettings$inclusion$restrictType,
  topT = globalSettings$inclusion$topT
)
czsum <- readRDS("../Data/Processed/czsum_allpredictors.RDS") %>%
  filter(Keep, signalname %in% inclSignals)

settings <- fread("../Data/Raw/SignalDoc.csv")[
  Acronym %in% czsum$signalname,
  .(
    pubname = Acronym,
    discrete = Cat.Form == "discrete",
    quantile = fifelse(is.na(`LS Quantile`), default_quantile, `LS Quantile`),
    quantile_recorded = !is.na(`LS Quantile`),
    nyse_breakpoints = !is.na(`Quantile Filter`) & `Quantile Filter` == "NYSE",
    sweight = tolower(`Stock Weight`),
    filter = fifelse(is.na(Filter), "", Filter)
  )
]
setorder(settings, pubname)
# A filter is a comma-separated list of conditions on prc, exchcd, shrcd, me
# and me_nyse20 (e.g. "abs(prc)>5, exchcd==1"); commas inside c(...) belong to
# a condition. All conditions must hold.
settings[, filter := vapply(
  strsplit(filter, ",(?![^()]*\\))", perl = TRUE),
  function(conditions) paste(trimws(conditions), collapse = " & "),
  character(1)
)]

# Stock-level data ------------------------------------------------------------

traits <- load_stock_traits()

# What the filters and value weights refer to, as of the signal month.
crsp <- as.data.table(readRDS("../Data/Raw/crspm.RData"))[, .(
  permno = as.integer(permno),
  yyyymm = yearmon_to_yyyymm(yearm),
  prc, exchcd, shrcd, me, ret
)]
crsp[, me_nyse20 := quantile(me[exchcd == 1], 0.2, na.rm = TRUE), by = yyyymm]
stock_info <- crsp[, .(permno, yyyymm, prc, exchcd, shrcd, me, me_nyse20)]
setkey(stock_info, permno, yyyymm)

# Not in CZSignals.parquet; signed like the others.
crsp_signals <- crsp[, .(
  permno, yyyymm, Price = -log(abs(prc)), Size = -log(me), STreversal = -ret
)]
cz_signal_names <- names(arrow::open_dataset(cz_signal_path))
rm(crsp)

# One predictor: signal month, stock information of that month, and the
# holding month's return and traits.
signal_panel <- function(pubname) {
  if (pubname %in% cz_signal_names) {
    x <- setDT(arrow::read_parquet(
      cz_signal_path, col_select = c("permno", "yyyymm", all_of(pubname))
    ))
    setnames(x, pubname, "signal")
    x[, `:=`(permno = as.integer(permno), yyyymm = as.integer(yyyymm))]
  } else if (pubname %in% names(crsp_signals)) {
    x <- crsp_signals[, .(permno, yyyymm, signal = get(pubname))]
  } else {
    return(NULL)
  }
  x <- stock_info[x[is.finite(signal)], on = .(permno, yyyymm)]
  x[, yyyymm := next_yyyymm(yyyymm)]
  traits[x, on = .(permno, yyyymm), nomatch = 0L]
}

# Original-paper portfolios, to judge the rebuilt ones against.
original <- fread("../Data/Raw/PredictorPortsFull.csv")[
  port == "LS" & signalname %in% settings$pubname & !is.na(ret),
  .(pubname = signalname, yyyymm = yearmon_to_yyyymm(as.yearmon(date)),
    ret_original = ret, nlong_original = Nlong, nshort_original = Nshort)
]

# Legs, trading activity, and validation --------------------------------------

build_predictor <- function(s) {
  x <- signal_panel(s$pubname)
  if (is.null(x)) return(NULL)
  # Stocks for which a filter condition cannot be evaluated are left out.
  universe <- if (s$filter == "") {
    x
  } else {
    x[which(eval(parse(text = s$filter), envir = x))]
  }
  legs <- list(
    deciles = assign_extreme_legs(x, globalSettings$universe$portnum),
    categories = assign_extreme_legs(
      x, globalSettings$universe$portnum, discrete = s$discrete
    ),
    original = if (s$discrete) {
      assign_extreme_legs(universe, discrete = TRUE)
    } else {
      assign_quantile_legs(universe, s$quantile, s$nyse_breakpoints)
    }
  )

  activity <- rbindlist(lapply(
    legs, aggregate_legs, min_stocks_per_leg = min_stocks_per_leg
  ), idcol = "leg_rule")

  # Long-minus-short return with the paper's stock weights (market equity of
  # the signal month for value weights), against the original portfolio.
  validation <- rbindlist(lapply(legs, function(l) {
    if (nrow(l) == 0L) return(NULL)
    l[, weight := if (s$sweight == "vw") fifelse(is.na(me), 0, me) else 1]
    rebuilt <- l[, .(
      ret_rebuilt = weighted.mean(ret[leg == "long"], weight[leg == "long"]) -
        weighted.mean(ret[leg == "short"], weight[leg == "short"]),
      nlong = sum(leg == "long"), nshort = sum(leg == "short")
    ), by = yyyymm][is.finite(ret_rebuilt)]
    m <- merge(rebuilt, original[pubname == s$pubname], by = "yyyymm")
    if (nrow(m) < 24L) return(NULL)
    m[, .(
      months = .N,
      cor_with_original = cor(ret_rebuilt, ret_original),
      mean_rebuilt = mean(ret_rebuilt),
      mean_original = mean(ret_original),
      median_nlong_ratio = median(nlong / nlong_original),
      median_nshort_ratio = median(nshort / nshort_original)
    )]
  }), idcol = "leg_rule")

  add_name <- function(dt) if (nrow(dt) > 0L) dt[, pubname := s$pubname]
  list(activity = add_name(activity), validation = add_name(validation))
}

built <- lapply(seq_len(nrow(settings)), function(i) build_predictor(settings[i]))
activity <- rbindlist(lapply(built, `[[`, "activity"))
validation <- rbindlist(lapply(built, `[[`, "validation"), fill = TRUE)
setcolorder(activity, c("pubname", "leg_rule", "yyyymm"))
setcolorder(validation, c("pubname", "leg_rule"))

saveRDS(
  list(
    activity = activity,
    settings = settings,
    validation = validation,
    metadata = list(
      min_stocks_per_leg = min_stocks_per_leg,
      default_quantile = default_quantile,
      portnum = globalSettings$universe$portnum,
      rebalancing = "monthly for every predictor"
    )
  ),
  "../Data/Processed/PublishedTradingActivity.RDS"
)

cat("Published predictors:", nrow(settings), "\n")
print(merge(
  activity[, .(predictors_with_legs = uniqueN(pubname)), by = leg_rule],
  validation[, .(
    median_cor = median(cor_with_original),
    share_cor_above_0.9 = mean(cor_with_original > 0.9),
    median_nlong_ratio = median(median_nlong_ratio),
    median_nshort_ratio = median(median_nshort_ratio)
  ), by = leg_rule],
  by = "leg_rule"
))
