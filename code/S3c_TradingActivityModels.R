# Estimate McLean-Pontiff (2016, Table VI) style trading-activity regressions
# for published predictors, their matched and uncorrelated data-mined
# benchmark, and the difference between the two.
#
# How to run: normally run through S3_Learning.R from code/.
# Inputs:  ../Data/Processed/trading_activity_panel.RDS (3f_PrepTradingActivity.R)
# Outputs: ../Data/Processed/trading_activity_models.RDS
#
# The regressions are those of S3a_MPStyleDecayModels.R with the long-short
# return replaced by a trading-activity measure of the stocks in the extreme
# portfolios. S3d_TradingActivityTables.R renders the cached models into TeX.

rm(list = ls())
source("0_Environment.R")

panel_path <- "../Data/Processed/trading_activity_panel.RDS"
if (!file.exists(panel_path)) {
  stop("Missing ", panel_path, ". Run 3f_PrepTradingActivity.R first.")
}
activity <- readRDS(panel_path)

# Outcomes in table order. As in McLean and Pontiff, the three log outcomes
# trend upward over the sample and get time fixed effects in the baseline;
# short interest is already a difference between the two legs of the same
# cross-section and does not.
outcomes <- list(
  log_var = list(label = "Variance", baseline_time_fe = TRUE),
  log_vol = list(label = "Trading Volume", baseline_time_fe = TRUE),
  log_dolvol = list(label = "Dollar Volume", baseline_time_fe = TRUE),
  si = list(label = "Short - Long Short Interest", baseline_time_fe = FALSE)
)

# One regression panel per outcome: published value, benchmark value, and
# their difference on the common complete-case sample from the original sample
# start onward. The dummies are defined as in S3a, so Post-Pub is the effect
# in addition to Post-Sample.
build_reg_panel <- function(panel, outcome) {
  panel %>%
    transmute(
      pubname, eventDate, calendarDate, sampstart, sampend, pubdate,
      pub = .data[[paste0(outcome, "_pub")]],
      dm = .data[[paste0(outcome, "_dm")]],
      postSample = ifelse(calendarDate >= sampend, 1, 0),
      postPub = ifelse(calendarDate >= pubdate, 1, 0)
    ) %>%
    mutate(diff = pub - dm) %>%
    filter(
      calendarDate >= sampstart,
      complete.cases(pub, dm, postSample, postPub)
    )
}

fit_outcome <- function(lhs, data, time_fe) {
  fixed_effects <- if (time_fe) "pubname + calendarDate" else "pubname"
  fixest::feols(
    stats::as.formula(paste0(lhs, " ~ postSample + postPub | ", fixed_effects)),
    data = data,
    cluster = ~pubname + calendarDate
  )
}

# Published / data-mined / difference under one fixed-effect choice.
fits_for <- function(data, time_fe) list(
  pub = fit_outcome("pub", data, time_fe),
  dm = fit_outcome("dm", data, time_fe),
  diff = fit_outcome("diff", data, time_fe)
)

models <- list()
sample_info <- list()
for (outcome in names(outcomes)) {
  reg_data <- build_reg_panel(activity$panel, outcome)
  if (nrow(reg_data) == 0L) {
    stop("The trading-activity regression panel is empty for ", outcome, ".")
  }
  time_fe <- outcomes[[outcome]]$baseline_time_fe
  models[[outcome]] <- list(
    baseline = fits_for(reg_data, time_fe),
    # The other fixed-effect choice, kept for robustness; not tabulated.
    alternative = fits_for(reg_data, !time_fe)
  )
  nobs_vec <- vapply(
    unlist(models[[outcome]], recursive = FALSE), stats::nobs, numeric(1)
  )
  stopifnot(length(unique(nobs_vec)) == 1L)

  sample_info[[outcome]] <- list(
    label = outcomes[[outcome]]$label,
    baseline_time_fe = time_fe,
    predictor_count = dplyr::n_distinct(reg_data$pubname),
    observation_count = nrow(reg_data),
    first_month = min(reg_data$calendarDate),
    last_month = max(reg_data$calendarDate),
    insample_mean_pub = mean(reg_data$pub[reg_data$postSample == 0]),
    insample_mean_dm = mean(reg_data$dm[reg_data$postSample == 0])
  )
  cat(
    "S3c", outcome, ":", nrow(reg_data), "signal-months,",
    sample_info[[outcome]]$predictor_count, "predictors,",
    format(sample_info[[outcome]]$first_month), "to",
    format(sample_info[[outcome]]$last_month), "\n"
  )
}

saveRDS(
  list(
    metadata = list(
      panel_path = panel_path,
      pair_fingerprint_sha256 = activity$metadata$pair_fingerprint_sha256,
      outcomes = sample_info
    ),
    models = models
  ),
  "../Data/Processed/trading_activity_models.RDS"
)
