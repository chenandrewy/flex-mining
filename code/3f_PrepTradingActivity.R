# Prepare the trading-activity panel behind the McLean-Pontiff (2016, Table VI)
# style regressions: variance, trading volume, dollar volume, and short interest
# of the stocks in each published predictor's extreme portfolios, next to the
# same measures for its matched and uncorrelated data-mined signals (benchmark
# A4, the benchmark of Panel (b) in the MP-style return tables).
#
# How to run: normally run through 3_Precompute.R (after 3a) from code/.
# Inputs:  ../Data/Processed/{raw_dm_benchmarks,dmcomp_sumstats,
#          czsum_allpredictors,czret_keeponly}.RDS, the versioned
#          LongShort.RData, ../Data/Raw/{crspm,CompustatAnnual}.RData, and the
#          Chen-Zimmermann firm-level signed predictors (release 2024_10) as
#          a parquet file or dataset with permno, yyyymm, and one column per
#          signal. The first of these that exists is used:
#            $TRADING_ACTIVITY_CZ_SIGNALS
#            ../Data/Processed/TimeFERobustness/opensourceap/signed_predictors_all_wide-2024_10.parquet
#              (written by Appendices/TimeFERobustness/download.R)
#            ../Data/Raw/TimeFERobustness/opensourceap/signed_predictors_dl_wide-2024_10.parquet
# Outputs: ../Data/Processed/trading_activity_panel.RDS
#          ../Data/tmpTradingActivityDat.fst and
#          ../Data/tmpTradingActivityTraits.fst (temporary, removed at the end)
#
# Neither the published nor the mined portfolios store which stocks they hold,
# so the legs are rebuilt here. Mined legs repeat the ranking of
# 2a_CompustatToLongshort.R; published legs apply the same extreme-decile rule
# to the Chen-Zimmermann signals. Traits are measured in the holding month and
# equal-weighted across stocks, whatever the predictor's own weighting.

rm(list = ls())

source("0_Environment.R")
source("helpers/dm_signals.R")
source("helpers/trading_activity.R")
library(doParallel)

benchmark_path <- "../Data/Processed/raw_dm_benchmarks.RDS"
dmcomp_path <- "../Data/Processed/dmcomp_sumstats.RDS"
dm_path <- paste0(
  "../Data/Processed/", globalSettings$universe$dataVersion, " LongShort.RData"
)
crsp_path <- "../Data/Raw/crspm.RData"
cz_signal_candidates <- c(
  Sys.getenv("TRADING_ACTIVITY_CZ_SIGNALS", unset = NA_character_),
  "../Data/Processed/TimeFERobustness/opensourceap/signed_predictors_all_wide-2024_10.parquet",
  "../Data/Raw/TimeFERobustness/opensourceap/signed_predictors_dl_wide-2024_10.parquet"
)
cz_signal_path <- cz_signal_candidates[
  !is.na(cz_signal_candidates) & file.exists(cz_signal_candidates)
][1]
if (is.na(cz_signal_path)) {
  stop(
    "No Chen-Zimmermann firm-level signal file found. Run ",
    "Appendices/TimeFERobustness/download.R or set TRADING_ACTIVITY_CZ_SIGNALS."
  )
}
output_path <- "../Data/Processed/trading_activity_panel.RDS"
tmp_panel_path <- "../Data/tmpTradingActivityDat.fst"
tmp_traits_path <- "../Data/tmpTradingActivityTraits.fst"

required_files <- c(
  benchmark_path, dmcomp_path, dm_path, crsp_path, cz_signal_path,
  "../Data/Raw/CompustatAnnual.RData"
)
missing_files <- required_files[!file.exists(required_files)]
if (length(missing_files) > 0) {
  stop("Missing trading-activity input(s): ", paste(missing_files, collapse = ", "))
}

trait_columns <- c("log_var", "log_vol", "log_dolvol", "si")

# Matched pairs --------------------------------------------------------------
# The pair list is not stored on disk. Recompute it as 3a does (the same steps
# as Appendices/SA13_MPStyleRegsIndividualDM.R) and insist on the fingerprint
# recorded with the benchmark, so these are the pairs behind Panel (b).

benchmark <- readRDS(benchmark_path)
benchmark_metadata <- benchmark$metadata$matched
dmcomp <- readRDS(dmcomp_path)
inclSignals <- restrictInclSignals(
  restrictType = globalSettings$inclusion$restrictType,
  topT = globalSettings$inclusion$topT
)
czsum <- readRDS("../Data/Processed/czsum_allpredictors.RDS") %>%
  filter(Keep, signalname %in% inclSignals) %>%
  setDT()
czret <- readRDS("../Data/Processed/czret_keeponly.RDS") %>%
  filter(signalname %in% inclSignals)

published_metadata <- czsum %>%
  as_tibble() %>%
  left_join(
    czret %>% distinct(signalname, pubdate),
    by = "signalname"
  ) %>%
  transmute(
    pubname = signalname,
    published_rbar = rbar,
    published_tstat = tstat,
    sampstart,
    sampend,
    sweight = tolower(sweight),
    pubdate
  ) %>%
  setDT()

message("Recomputing matched pairs in memory...")
pair_data <- build_matched_uncorr_pair_data(
  dmcomp$insampsum,
  published_metadata,
  dmcomp$name
)
matched_pairs <- pair_data$uncorr_pairs[, .(pubname, matched_name, sign)]
pair_fingerprint <- matched_pair_fingerprint(pair_data$uncorr_pairs)
stopifnot(
  benchmark_metadata$pair_count == nrow(matched_pairs),
  identical(benchmark_metadata$pair_fingerprint_sha256, pair_fingerprint),
  !anyDuplicated(matched_pairs, by = c("pubname", "matched_name"))
)
rm(pair_data, dmcomp, czsum, published_metadata)
gc()

# One row per predictor-month of the matched benchmark panel. The trading
# activity panel is a subset of the sample behind the return regressions.
skeleton <- as.data.table(benchmark$matched)[
  , .(pubname, eventDate, calendarDate, sampstart, sampend, pubdate)
]
skeleton[, yyyymm := yearmon_to_yyyymm(calendarDate)]
pubnames <- sort(unique(skeleton$pubname))
rm(benchmark)

cat(
  "Trading activity inputs:", nrow(matched_pairs), "matched pairs,",
  uniqueN(matched_pairs$matched_name), "distinct mined signals,",
  length(pubnames), "published predictors\n"
)

# Stock-level traits ---------------------------------------------------------

traits <- load_stock_traits(crsp_path, cz_signal_path)

# Published predictors -------------------------------------------------------
# Signals observed in month t form the portfolio held in month t + 1.

crsp_signals <- as.data.table(readRDS(crsp_path))[, .(
  permno = as.integer(permno),
  yyyymm = yearmon_to_yyyymm(yearm),
  # Not in the bulk Chen-Zimmermann download; signed like the others.
  Price = -log(abs(prc)),
  Size = -log(me),
  STreversal = -ret
)]
holding_returns <- traits[, .(permno, yyyymm, ret)]
cz_signals <- arrow::open_dataset(cz_signal_path)
cz_signal_names <- names(cz_signals)

published_signal <- function(pubname) {
  if (pubname %in% cz_signal_names) {
    x <- as.data.table(
      cz_signals |>
        dplyr::select(permno, yyyymm, dplyr::all_of(pubname)) |>
        dplyr::collect()
    )
    setnames(x, pubname, "signal")
    x[, `:=`(permno = as.integer(permno), yyyymm = as.integer(yyyymm))]
  } else if (pubname %in% names(crsp_signals)) {
    x <- crsp_signals[, .(permno, yyyymm, signal = get(pubname))]
  } else {
    return(NULL)
  }
  x <- x[is.finite(signal)]
  x[, yyyymm := next_yyyymm(yyyymm)]
  holding_returns[x, on = .(permno, yyyymm), nomatch = 0L]
}

# The mined signals pass the common gate of at least minNumStocks / 2 stocks in
# each leg in every in-sample month (apply_common_gates). Published signals are
# held to the same number month by month, which removes the months in which a
# discrete or thinly covered signal puts a handful of stocks in a leg.
min_stocks_per_leg <- globalSettings$benchmark$gates$minNumStocks / 2

message("Building published-predictor trading activity...")
published_traits <- rbindlist(lapply(pubnames, function(pubname) {
  x <- published_signal(pubname)
  if (is.null(x)) return(NULL)
  out <- aggregate_leg_traits(
    assign_extreme_legs(x, globalSettings$universe$portnum), traits,
    min_stocks_per_leg = min_stocks_per_leg
  )
  if (is.null(out)) return(NULL)
  out[, pubname := pubname]
}))
rm(crsp_signals, holding_returns)

pub_unavailable <- setdiff(pubnames, cz_signal_names) %>%
  setdiff(c("Price", "Size", "STreversal"))
pub_no_legs <- setdiff(pubnames, c(unique(published_traits$pubname), pub_unavailable))
cat(
  "Published predictors with decile legs:", uniqueN(published_traits$pubname),
  "of", length(pubnames), "\n",
  " no firm-level signal:", paste(pub_unavailable, collapse = ", "), "\n",
  " never fill both extreme deciles:", paste(pub_no_legs, collapse = ", "), "\n"
)

# Discrete signals can put most of the cross-section in one leg; keep the leg
# sizes with the output so such predictors can be identified.
published_leg_sizes <- published_traits[, .(
  months = .N,
  median_nstock_long = median(nstock_long),
  median_nstock_short = median(nstock_short)
), by = pubname]

# How close the rebuilt decile portfolios are to the original-paper portfolios
# behind the return regressions. Reported, not enforced: the constructions
# differ by design.
published_return_check <- merge(
  published_traits[, .(pubname, yyyymm, ret_ls)],
  as.data.table(czret)[, .(
    pubname = signalname, yyyymm = yearmon_to_yyyymm(date), ret_original = ret
  )],
  by = c("pubname", "yyyymm")
)[, .(
  cor_with_original = cor(ret_ls, ret_original),
  months = .N
), by = pubname][order(cor_with_original)]
cat("Rebuilt vs original published long-short returns, lowest correlations:\n")
print(head(published_return_check, 10))
rm(czret)

# Matched data-mined signals -------------------------------------------------

dm <- readRDS(dm_path)
dm_settings <- dm$user$data
portnum <- unique(dm$port_list$portnum)
stopifnot(length(portnum) == 1L)
matched_pairs[, matched_name := as(matched_name, class(dm$signal_list$signalid)[1])]
stopifnot(!anyNA(matched_pairs$matched_name))
needed_signals <- as.data.table(dm$signal_list)[
  signalid %in% unique(matched_pairs$matched_name)
]
stopifnot(nrow(needed_signals) == uniqueN(matched_pairs$matched_name))

# Stored mined returns of the needed signals, to confirm the rebuilt legs.
ew_portid <- dm$port_list$portid[dm$port_list$sweight == "ew"]
stopifnot(length(ew_portid) == 1L)
stored_dm_returns <- as.data.table(dm$ret)[
  portid == ew_portid & signalid %in% needed_signals$signalid,
  .(signalid, yyyymm = yearmon_to_yyyymm(yearm), ret_stored = ret,
    nstock_long_stored = nstock_long, nstock_short_stored = nstock_short)
]
rm(dm)
gc()

message("Building the stock panel for the matched mined signals...")
xall <- unique(na.omit(c(needed_signals$v1, needed_signals$v2)))
stock_panel <- build_dm_stock_panel(
  readRDS("../Data/Raw/CompustatAnnual.RData"), xall, dm_settings
)
# dataset_to_signal() returns lagged signals in permno, ret_yearm order.
setorder(stock_panel, permno, ret_yearm)
fst::write_fst(stock_panel, tmp_panel_path)
fst::write_fst(traits, tmp_traits_path)
rm(stock_panel)
gc()

# Trading activity of one mined signal, on the unsigned signal (long = top
# decile, as in 2a). The matched pair's sign is applied when aggregating.
dm_signal_traits <- function(signal_row, traits) {
  two_variables <- !is.na(signal_row$v2) && signal_row$v1 != signal_row$v2
  columns <- c("permno", "ret_yearm", "ret", signal_row$v1)
  if (two_variables) columns <- c(columns, signal_row$v2)
  smalldat <- fst::read_fst(tmp_panel_path, columns = columns) %>% as_tibble()
  colnames(smalldat)[4] <- "v1"
  if (two_variables) {
    colnames(smalldat)[5] <- "v2"
  } else if (!is.na(signal_row$v2)) {
    smalldat$v2 <- smalldat$v1
  }
  smalldat$signal <- dataset_to_signal(form = signal_row$signal_form, dt = smalldat)

  ranked <- data.table(
    permno = smalldat$permno,
    yyyymm = yearmon_to_yyyymm(smalldat$ret_yearm),
    signal = smalldat$signal,
    ret = smalldat$ret
  )
  out <- aggregate_leg_traits(assign_extreme_legs(ranked, portnum), traits)
  if (is.null(out)) return(NULL)
  out[, signalid := signal_row$signalid]
}

message(
  "Building trading activity for ", nrow(needed_signals), " mined signals on ",
  globalSettings$compute$num_cores, " core(s)..."
)
num_cores <- min(globalSettings$compute$num_cores, nrow(needed_signals))
chunks <- split(
  needed_signals, rep_len(seq_len(num_cores), nrow(needed_signals))
)
run_chunk <- function(chunk) {
  # Each worker reads the traits once; they are too large to ship per signal.
  worker_traits <- data.table::setDT(fst::read_fst(tmp_traits_path))
  data.table::setkey(worker_traits, permno, yyyymm)
  data.table::rbindlist(lapply(seq_len(nrow(chunk)), function(i) {
    dm_signal_traits(chunk[i], worker_traits)
  }))
}
if (num_cores > 1) {
  setDTthreads(1)
  threads_fst(1)
  cl <- makePSOCKcluster(num_cores)
  registerDoParallel(cl)
  dm_traits <- foreach(
    chunk = chunks,
    .combine = rbind,
    .packages = c("data.table", "dplyr", "zoo", "fst"),
    .export = c(
      "run_chunk", "dm_signal_traits", "dataset_to_signal",
      "assign_extreme_legs", "aggregate_leg_traits", "yearmon_to_yyyymm",
      "tmp_panel_path", "tmp_traits_path", "portnum"
    )
  ) %dopar% run_chunk(chunk)
  stopCluster(cl)
  setDTthreads()
} else {
  dm_traits <- rbindlist(lapply(chunks, run_chunk))
}
file.remove(tmp_panel_path, tmp_traits_path)

# The rebuilt legs must reproduce the equal-weighted mined returns.
dm_return_check <- merge(
  dm_traits[, .(signalid, yyyymm, ret_ls, nstock_long, nstock_short)],
  stored_dm_returns,
  by = c("signalid", "yyyymm")
)
stopifnot(
  "Rebuilt mined legs cover different months than LongShort.RData" =
    nrow(dm_return_check) == nrow(stored_dm_returns) &&
    nrow(dm_return_check) == nrow(dm_traits),
  "Rebuilt mined legs hold different stocks than LongShort.RData" =
    dm_return_check[, all(nstock_long == nstock_long_stored) &&
                      all(nstock_short == nstock_short_stored)],
  "Rebuilt mined legs earn different returns than LongShort.RData" =
    dm_return_check[, max(abs(ret_ls - ret_stored))] < 1e-6
)
rm(stored_dm_returns, dm_return_check)

# Average across each predictor's matched signals, as the return benchmark
# does. A pair with sign = -1 trades the mined signal upside down, which swaps
# its legs: that flips the short-minus-long short interest and leaves the
# either-leg averages unchanged.
pair_traits <- merge(
  matched_pairs,
  dm_traits,
  by.x = "matched_name",
  by.y = "signalid",
  allow.cartesian = TRUE
)
pair_traits[, si := sign * si]
matched_traits <- pair_traits[, c(
  lapply(.SD, function(v) mean(v, na.rm = TRUE)),
  list(n_dm_available = .N)
), by = .(pubname, yyyymm), .SDcols = trait_columns]
for (column in trait_columns) {
  set(matched_traits, which(is.nan(matched_traits[[column]])), column, NA_real_)
}
rm(pair_traits, dm_traits)

# Panel ----------------------------------------------------------------------

panel <- merge(
  skeleton,
  published_traits[, c("pubname", "yyyymm", trait_columns, "nstock_long",
                       "nstock_short"), with = FALSE],
  by = c("pubname", "yyyymm"),
  all.x = TRUE
)
setnames(
  panel,
  c(trait_columns, "nstock_long", "nstock_short"),
  c(paste0(trait_columns, "_pub"), "nstock_long_pub", "nstock_short_pub")
)
panel <- merge(panel, matched_traits, by = c("pubname", "yyyymm"), all.x = TRUE)
setnames(panel, trait_columns, paste0(trait_columns, "_dm"))
panel[, yyyymm := NULL]
setorder(panel, pubname, calendarDate)

saveRDS(
  list(
    metadata = list(
      benchmark_path = benchmark_path,
      cz_signal_path = cz_signal_path,
      pair_fingerprint_sha256 = pair_fingerprint,
      pair_count = nrow(matched_pairs),
      mined_signal_count = nrow(needed_signals),
      portnum = portnum,
      published_without_signal = pub_unavailable,
      published_without_decile_legs = pub_no_legs,
      published_min_stocks_per_leg = min_stocks_per_leg,
      published_leg_sizes = published_leg_sizes,
      published_return_check = published_return_check,
      definitions = c(
        log_var = "log of the mean squared monthly return across stocks in either leg",
        log_vol = "log of mean shares traded (CRSP native unit) across stocks in either leg",
        log_dolvol = "log of mean shares traded times price across stocks in either leg",
        si = "100 x (mean short interest ratio in the short leg minus the long leg)"
      )
    ),
    panel = panel
  ),
  output_path
)
cat(
  "Wrote", output_path, "with", nrow(panel), "predictor-months;",
  panel[!is.na(log_vol_pub) & !is.na(log_vol_dm), uniqueN(pubname)],
  "predictors have both published and mined trading volume\n"
)
