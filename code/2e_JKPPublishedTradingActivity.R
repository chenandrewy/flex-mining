# Trading activity of the stocks in the JKP characteristics' extreme
# portfolios: 2d_PublishedTradingActivity.R with the Jensen-Kelly-Pedersen
# (JKP) stock-level signals in place of the Chen-Zimmermann (CZ) ones. Only
# the signal data change. Selection, leg rules, filters, timing, minimum leg
# size and the trait definitions are those of 1_Download_and_Clean.R, 2d and
# helpers/trading_activity.R.
#
# Selection (the CZ rule, 1_Download_and_Clean.R and restrictInclSignals):
#   at most topT characteristics per paper (JKP `cite`) by |in-sample t|,
#   then Keep = in-sample mean > 0.15 %/month and >= 108 post-sample months.
#   In-sample statistics come from JKP's published long-short factor returns
#   (capped value weights, the JKP default). CZ's predictability rating has
#   no JKP counterpart and is not applied.
# Dates as in 1_Download_and_Clean.R: sampstart = July of the first in-sample
#   year, sampend = December of the last, pubdate = December of the cite year.
# Leg rules, as 2d:
#   deciles     extreme deciles for every characteristic
#   categories  deciles; for discrete characteristics (median distinct values
#               per month below discrete_max_values) highest against lowest
#   original    the portfolio settings of the CZ predictor the characteristic
#               matches through the JKP-CZ crosswalk (copied from
#               Appendices/TimeFERobustness/estimate.R): its stock filter,
#               long-short quantile and NYSE breakpoints. Unmatched
#               characteristics get 2d's default (quintile, no filter).
#
# How to run: from code/, Rscript 2e_JKPPublishedTradingActivity.R (~15 min).
# Inputs:  ../Data/Raw/jkp_data.csv.csv (JKP stock-level characteristics),
#          ../Data/Raw/TimeFERobustness/jkp/factor_details.xlsx and
#          [usa]_[all_factors]_[monthly]_[vw_cap].zip,
#          ../Data/Raw/TimeFERobustness/opensourceap/Comparison_to_MetaReplications.csv,
#          ../Data/Raw/{crspm.RData,CZSignals.parquet,SignalDoc.csv}
# Outputs: ../Data/Processed/JKPPublishedTradingActivity.RDS, a list with
#   activity    one row per characteristic, leg rule and month (2d's layout)
#   settings    selection statistics, dates, discrete flag, CZ match and the
#               portfolio settings used for each characteristic
#   validation  correlation of each rebuilt long-short return with the
#               published JKP factor
#   metadata    counts at each selection step and the parameters used

rm(list = ls())

source("0_Environment.R")
source("helpers/trading_activity.R")

jkp_path <- "../Data/Raw/jkp_data.csv.csv"
jkp_raw_dir <- "../Data/Raw/TimeFERobustness/jkp"
details_path <- file.path(jkp_raw_dir, "factor_details.xlsx")
factor_zip <- file.path(jkp_raw_dir, "[usa]_[all_factors]_[monthly]_[vw_cap].zip")
hxz_path <- "../Data/Raw/TimeFERobustness/opensourceap/Comparison_to_MetaReplications.csv"
require_files(
  c(jkp_path, details_path, factor_zip, hxz_path, "../Data/Raw/crspm.RData",
    "../Data/Raw/CZSignals.parquet", "../Data/Raw/SignalDoc.csv"),
  "JKP published trading-activity"
)

# As in 2d and 1_Download_and_Clean.R.
min_stocks_per_leg <- globalSettings$benchmark$gates$minNumStocks / 2
default_quantile <- 0.2
portnum <- globalSettings$universe$portnum
topT <- globalSettings$inclusion$topT
rbar_min <- 0.15
postsamp_months_min <- 9 * 12
# A characteristic with fewer distinct values than this in the median month
# cannot fill deciles reliably and is treated like CZ's discrete predictors.
discrete_max_values <- 20

# JKP metadata and published factor returns -------------------------------------

# Year parsers copied from Appendices/TimeFERobustness/setup.R.
parse_first_year <- function(x) {
  answer <- rep(NA_integer_, length(x))
  good <- !is.na(x) & grepl("[12][0-9]{3}", x)
  answer[good] <- as.integer(sub(".*?([12][0-9]{3}).*", "\\1", x[good], perl = TRUE))
  answer
}
parse_period <- function(x, which = c("start", "end")) {
  which <- match.arg(which)
  years <- regmatches(x, gregexpr("[12][0-9]{3}", x))
  position <- if (which == "start") 1L else 2L
  vapply(years, function(value) {
    if (length(value) < position) NA_integer_ else as.integer(value[position])
  }, integer(1))
}

meta <- as.data.table(readxl::read_excel(details_path, sheet = "details"))[
  !is.na(abr_jkp) & nzchar(abr_jkp)
]
meta <- meta[, .(
  pubname = abr_jkp, abr_hxz, jkp_name = name_new, cite,
  direction = as.integer(direction),
  SampleStartYear = parse_period(`in-sample period`, "start"),
  SampleEndYear = parse_period(`in-sample period`, "end"),
  pubYear = parse_first_year(cite)
)]
stopifnot(!anyDuplicated(meta$pubname), all(meta$direction %in% c(-1L, 1L)))
meta[, `:=`(
  sampstart = as.yearmon(paste0(SampleStartYear, "-07")),
  sampend = as.yearmon(paste0(SampleEndYear, "-12")),
  pubdate = as.yearmon(paste0(pubYear, "-12"))
)]

# Published factor returns, already signed by `direction`; decimal -> percent.
factor_dir <- tempfile("jkp-factors-")
dir.create(factor_dir)
factors <- fread(unzip(factor_zip, exdir = factor_dir))
unlink(factor_dir, recursive = TRUE)
stopifnot(all(factors$location == "usa"), all(factors$weighting == "vw_cap"))
factors <- factors[, .(
  pubname = name, date = as.yearmon(as.IDate(date)), ret = 100 * ret,
  factor_direction = direction
)]
stopifnot(
  median(abs(factors$ret)) > 0.1, median(abs(factors$ret)) < 10,
  !anyDuplicated(factors, by = c("pubname", "date"))
)
dir_check <- unique(factors[, .(pubname, factor_direction)])[meta, on = "pubname"]
stopifnot(dir_check[!is.na(factor_direction), all(factor_direction == direction)])

# Selection ----------------------------------------------------------------------

insamp <- factors[meta, on = "pubname", nomatch = 0L][
  date >= sampstart & date <= sampend,
  .(rbar = mean(ret), tstat = mean(ret) / sd(ret) * sqrt(.N), nobs_insamp = .N),
  by = pubname
]
postsamp <- factors[meta, on = "pubname", nomatch = 0L][
  date > sampend, .(nobs_postsamp = .N), by = pubname
]
settings <- merge(meta, insamp, by = "pubname", all.x = TRUE)
settings <- merge(settings, postsamp, by = "pubname", all.x = TRUE)
settings[is.na(nobs_postsamp), nobs_postsamp := 0L]
settings[, `:=`(
  dates_ok = !is.na(pubYear) & !is.na(rbar),
  rbar_ok = !is.na(rbar) & rbar > rbar_min,
  n_ok = nobs_postsamp >= postsamp_months_min
)]
settings[, Keep := dates_ok & rbar_ok & n_ok]
# restrictInclSignals ranks every predictor of a paper by |t|, kept or not.
setorder(settings, cite, -tstat)
settings[, rank_in_paper := frank(-abs(tstat), ties.method = "first", na.last = TRUE),
         by = cite]
settings[, topT_ok := rank_in_paper <= topT]
settings[, selected := Keep & topT_ok]
setorder(settings, pubname)

selection_counts <- settings[, .(
  characteristics = .N, dates_ok = sum(dates_ok), rbar_ok = sum(dates_ok & rbar_ok),
  keep = sum(Keep), selected = sum(selected)
)]
cat("JKP selection:\n")
print(selection_counts)

# JKP-CZ crosswalk (copied from Appendices/TimeFERobustness/estimate.R:562-640) ----

normalize_id <- function(x) tolower(gsub("[^A-Za-z0-9]", "", x))
strip_holding_period <- function(x) sub("(12|6|1)$", "", x)
cz_renames <- c(
  IdioRisk = "IdioVol3F", zerotrade = "zerotrade6M",
  zerotradeAlt1 = "zerotrade1M", zerotradeAlt12 = "zerotrade12M"
)
hxz <- fread(hxz_path, encoding = "UTF-8")[metastudy == "HXZ"]
hxz[, ourname := fifelse(ourname %in% names(cz_renames),
                         unname(cz_renames[ourname]), ourname)]
hxz[, `:=`(id_norm = normalize_id(theirname),
           id_base = strip_holding_period(normalize_id(theirname)))]
manual_crosswalk <- data.table(
  pubname = c("resff3_6_1", "resff3_12_1", "iskew_hxz4_21d",
              "inv_gr1a", "ivol_capm_21d", "beta_dimson_21d"),
  cz_signalname = c("ResidualMomentum6m", "ResidualMomentum", "ReturnSkewQF",
                    "ChInv", "IdioVolCAPM", "BetaDimson")
)
match_one <- function(jkp_id, hxz_mnemonic) {
  manual <- manual_crosswalk[pubname == jkp_id, cz_signalname]
  if (length(manual)) return(manual)
  key <- normalize_id(hxz_mnemonic)
  if (is.na(hxz_mnemonic) || !nzchar(key)) return(NA_character_)
  candidates <- if (nchar(key) >= 2L) {
    unique(hxz[id_norm == key | id_base == key, ourname])
  } else {
    unique(hxz[id_norm == key, ourname])
  }
  if (length(candidates) == 1L) candidates else NA_character_
}
settings[, cz_signalname := unlist(Map(match_one, pubname, abr_hxz))]

# Portfolio settings of the matched CZ predictor, parsed as in 2d.
cz_doc <- fread("../Data/Raw/SignalDoc.csv")[, .(
  cz_signalname = Acronym,
  cz_category = `Cat.Signal`,
  quantile = fifelse(is.na(`LS Quantile`), default_quantile, `LS Quantile`),
  nyse_breakpoints = !is.na(`Quantile Filter`) & `Quantile Filter` == "NYSE",
  filter = fifelse(is.na(Filter), "", Filter)
)]
cz_doc[, filter := vapply(
  strsplit(filter, ",(?![^()]*\\))", perl = TRUE),
  function(conditions) paste(trimws(conditions), collapse = " & "),
  character(1)
)]
stopifnot(all(na.omit(settings$cz_signalname) %in% cz_doc$cz_signalname))
settings <- merge(settings, cz_doc, by = "cz_signalname", all.x = TRUE)
settings[, original_source := fifelse(is.na(cz_signalname), "default", "cz_match")]
settings[is.na(cz_signalname), `:=`(
  quantile = default_quantile, nyse_breakpoints = FALSE, filter = ""
)]
setcolorder(settings, "pubname")
setorder(settings, pubname)

# Stock-level data (as 2d) -------------------------------------------------------

traits <- load_stock_traits()

crsp <- as.data.table(readRDS("../Data/Raw/crspm.RData"))[, .(
  permno = as.integer(permno),
  yyyymm = yearmon_to_yyyymm(yearm),
  prc, exchcd, shrcd, me
)]
crsp[, me_nyse20 := quantile(me[exchcd == 1], 0.2, na.rm = TRUE), by = yyyymm]
setkey(crsp, permno, yyyymm)

selected <- settings[selected == TRUE]
jkp <- fread(
  jkp_path, select = c("excntry", "eom", "permno", selected$pubname),
  nThread = globalSettings$compute$num_cores, showProgress = FALSE
)
# A few columns (e.g. capx_gr2, ebit_sale) hold quoted empty strings, which
# fread keeps as text. Convert them, making sure blanks are all that is lost.
for (col in selected$pubname[!vapply(jkp[, selected$pubname, with = FALSE], is.numeric, logical(1))]) {
  v <- jkp[[col]]
  num <- suppressWarnings(as.numeric(v))
  stopifnot(all(is.na(v[is.na(num)]) | trimws(v[is.na(num)]) == ""))
  set(jkp, j = col, value = num)
}
stopifnot(all(jkp$excntry == "USA"))
jkp <- jkp[!is.na(permno)]
jkp[, `:=`(
  permno = as.integer(permno),
  yyyymm = as.integer(substr(eom, 1, 4)) * 100L + as.integer(substr(eom, 6, 7)),
  excntry = NULL, eom = NULL
)]
stopifnot(!anyDuplicated(jkp, by = c("permno", "yyyymm")))
setkey(jkp, permno, yyyymm)

# One characteristic: signed signal of month t with the stock information of
# that month, then the holding month's return and traits (2d's signal_panel).
signal_panel <- function(pubname, direction) {
  x <- jkp[, .(permno, yyyymm, signal = direction * get(pubname))][is.finite(signal)]
  x <- crsp[x, on = .(permno, yyyymm)]
  x[, yyyymm := next_yyyymm(yyyymm)]
  traits[x, on = .(permno, yyyymm), nomatch = 0L]
}

# Legs, trading activity, validation ---------------------------------------------

build_characteristic <- function(s) {
  x <- signal_panel(s$pubname, s$direction)
  distinct <- x[, .(n = uniqueN(signal), N = .N), by = yyyymm][N >= 100, median(n)]
  discrete <- isTRUE(distinct < discrete_max_values)
  universe <- if (s$filter == "") x else x[which(eval(parse(text = s$filter), envir = x))]
  legs <- list(
    deciles = assign_extreme_legs(x, portnum),
    categories = assign_extreme_legs(x, portnum, discrete = discrete),
    original = if (discrete) {
      assign_extreme_legs(universe, discrete = TRUE)
    } else {
      assign_quantile_legs(universe, s$quantile, s$nyse_breakpoints)
    }
  )
  activity <- rbindlist(lapply(
    legs, aggregate_legs, min_stocks_per_leg = min_stocks_per_leg
  ), idcol = "leg_rule")

  # Equal-weighted rebuilt long-short return against the published factor
  # (terciles, NYSE breakpoints, capped value weights): a sanity check only.
  published <- factors[pubname == s$pubname, .(yyyymm = yearmon_to_yyyymm(date), ret_jkp = ret)]
  validation <- rbindlist(lapply(legs, function(l) {
    if (nrow(l) == 0L) return(NULL)
    m <- merge(
      l[, .(ret_rebuilt = mean(ret[leg == "long"]) - mean(ret[leg == "short"])),
        by = yyyymm][is.finite(ret_rebuilt)],
      published, by = "yyyymm"
    )
    if (nrow(m) < 24L) return(NULL)
    m[, .(months = .N, cor_with_jkp = cor(ret_rebuilt, ret_jkp),
          mean_rebuilt = mean(ret_rebuilt), mean_jkp = mean(ret_jkp))]
  }), idcol = "leg_rule")

  add_name <- function(dt) if (nrow(dt) > 0L) dt[, pubname := s$pubname]
  list(
    activity = add_name(activity), validation = add_name(validation),
    discrete = data.table(pubname = s$pubname, median_distinct = distinct, discrete = discrete)
  )
}

built <- lapply(seq_len(nrow(selected)), function(i) {
  if (i %% 10 == 0) cat("characteristic", i, "of", nrow(selected), "\n")
  build_characteristic(selected[i])
})
activity <- rbindlist(lapply(built, `[[`, "activity"))
validation <- rbindlist(lapply(built, `[[`, "validation"), fill = TRUE)
settings <- merge(settings, rbindlist(lapply(built, `[[`, "discrete")),
                  by = "pubname", all.x = TRUE)
setcolorder(activity, c("pubname", "leg_rule", "yyyymm"))
setcolorder(validation, c("pubname", "leg_rule"))

saveRDS(
  list(
    activity = activity,
    settings = settings,
    validation = validation,
    metadata = list(
      selection_counts = selection_counts,
      min_stocks_per_leg = min_stocks_per_leg,
      default_quantile = default_quantile,
      portnum = portnum, topT = topT, rbar_min = rbar_min,
      postsamp_months_min = postsamp_months_min,
      discrete_max_values = discrete_max_values,
      factor_returns = basename(factor_zip),
      rebalancing = "monthly for every characteristic"
    )
  ),
  "../Data/Processed/JKPPublishedTradingActivity.RDS"
)

cat("Selected characteristics:", nrow(selected), "\n")
cat("Discrete:", paste(settings[discrete == TRUE, pubname], collapse = ", "), "\n")
cat("Original rule from a CZ match:", selected[original_source == "cz_match", .N],
    "; default:", selected[original_source == "default", .N], "\n")
print(merge(
  activity[, .(characteristics_with_legs = uniqueN(pubname)), by = leg_rule],
  validation[, .(median_cor = median(cor_with_jkp),
                 share_cor_above_0.9 = mean(cor_with_jkp > 0.9)), by = leg_rule],
  by = "leg_rule"
))
