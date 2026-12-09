# Estimate McLean-Pontiff (2016, Table VI) style trading-activity regressions
# for published predictors, their data-mined benchmark, and the difference
# between the two.
#
# How to run: normally run through S3_Learning.R from code/.
# Inputs:  ../Data/Processed/trading_activity_panel.RDS (3f_PrepTradingActivity.R)
# Outputs: ../Data/Processed/trading_activity_models.RDS
#
# The regressions are those of S3a_MPStyleDecayModels.R with the long-short
# return replaced by a trading-activity measure of the stocks in the extreme
# portfolios. S3d_TradingActivityTables.R renders the cached results into TeX.

rm(list = ls())
source("0_Environment.R")
source("helpers/trading_activity.R")

panel_path <- "../Data/Processed/trading_activity_panel.RDS"
require_files(
  panel_path, "trading-activity panel", "Run 3f_PrepTradingActivity.R first."
)
activity <- readRDS(panel_path)

# Specifications: a data-mined benchmark (matched = matched and uncorrelated,
# broad = |t| > 2 and uncorrelated) crossed with how the published predictors'
# legs are formed and which predictors are kept.
#   Deciles     extreme deciles for every predictor (most discrete ones drop
#               out because they cannot fill both deciles)
#   Continuous  extreme deciles, continuous predictors only
#   Categories  extreme deciles for continuous predictors, highest against
#               lowest signal value for discrete ones
#   Original    the original paper's stock filter and long-short quantile
#               (see 2d_PublishedTradingActivity.R)
leg_rules <- list(
#  Deciles = list(pub_suffix = "_pub", continuous_only = FALSE),
#  Continuous = list(pub_suffix = "_pub", continuous_only = TRUE),
#  Categories = list(pub_suffix = "_pubcat", continuous_only = FALSE),
  Original = list(pub_suffix = "_puborig", continuous_only = FALSE)
)
specs <- list()
for (benchmark_name in c("matched", "broad")) {
  for (rule_name in names(leg_rules)) {
    specs[[paste(benchmark_name, rule_name, sep = "_")]] <- c(
      list(benchmark = benchmark_name, leg_rule = rule_name),
      leg_rules[[rule_name]]
    )
  }
}

# Every outcome 3f carried into the panel, with its label and default fixed
# effects (see trading_activity_outcomes). Each is estimated with and without
# time fixed effects; S3d chooses what to tabulate.
outcomes <- trading_activity_outcomes[
  intersect(names(trading_activity_outcomes), activity$metadata$outcomes)
]

# Left-hand sides: published value (pub), benchmark value (dm), and their
# difference (diff). The broad benchmark also has the |t| > 2 mined signals
# before the correlation screen (dmall); dm is then the uncorrelated subset.
lhs_for <- function(spec) {
  if (spec$benchmark == "broad") c("pub", "dmall", "dm", "diff") else c("pub", "dm", "diff")
}

# One regression panel per specification and outcome, on the common
# complete-case sample from the original sample start onward. The dummies are
# defined as in S3a, so Post-Pub is the effect in addition to Post-Sample.
build_reg_panel <- function(spec, outcome) {
  activity$panel %>%
    filter(benchmark == spec$benchmark, !(spec$continuous_only & discrete)) %>%
    transmute(
      pubname, eventDate, calendarDate, sampstart, sampend, pubdate,
      pub = .data[[paste0(outcome, spec$pub_suffix)]],
      dm = .data[[paste0(outcome, "_dm")]],
      dmall = .data[[paste0(outcome, "_dmall")]],
      postSample = ifelse(calendarDate >= sampend, 1, 0),
      postPub = ifelse(calendarDate >= pubdate, 1, 0)
    ) %>%
    mutate(diff = pub - dm) %>%
    filter(
      calendarDate >= sampstart,
      complete.cases(across(all_of(lhs_for(spec))))
    )
}

# Keep what the tables need rather than the fitted objects, which would add
# up to several hundred MB across specifications.
fit_outcome <- function(lhs, data, time_fe) {
  fixed_effects <- if (time_fe) "pubname + calendarDate" else "pubname"
  fit <- fixest::feols(
    stats::as.formula(paste0(lhs, " ~ postSample + postPub | ", fixed_effects)),
    data = data,
    cluster = ~pubname + calendarDate,
    notes = FALSE
  )
  list(
    coeftable = fixest::coeftable(fit),
    nobs = stats::nobs(fit),
    wr2 = as.numeric(fixest::fitstat(fit, "wr2")$wr2)
  )
}

# Every left-hand side under one fixed-effect choice.
fits_for <- function(data, lhs, time_fe) {
  lapply(setNames(lhs, lhs), fit_outcome, data = data, time_fe = time_fe)
}

models <- list()
sample_info <- list()
for (spec_name in names(specs)) {
  for (outcome in names(outcomes)) {
    reg_data <- build_reg_panel(specs[[spec_name]], outcome)
    if (nrow(reg_data) == 0L) {
      stop("The trading-activity regression panel is empty for ", spec_name,
           ", ", outcome, ".")
    }
    lhs <- lhs_for(specs[[spec_name]])
    models[[spec_name]][[outcome]] <- list(
      time_fe = fits_for(reg_data, lhs, TRUE),
      no_time_fe = fits_for(reg_data, lhs, FALSE)
    )
    sample_info[[spec_name]][[outcome]] <- list(
      label = outcomes[[outcome]]$label,
      default_time_fe = outcomes[[outcome]]$time_fe,
      predictor_count = dplyr::n_distinct(reg_data$pubname),
      observation_count = nrow(reg_data),
      first_month = min(reg_data$calendarDate),
      last_month = max(reg_data$calendarDate)
    )
    cat(
      "S3c", spec_name, outcome, ":", nrow(reg_data), "signal-months,",
      sample_info[[spec_name]][[outcome]]$predictor_count, "predictors\n"
    )
  }
}

saveRDS(
  list(
    metadata = list(
      panel_path = panel_path,
      pair_fingerprint_sha256 = activity$metadata$pair_fingerprint_sha256,
      specs = specs,
      outcomes = sample_info
    ),
    models = models
  ),
  "../Data/Processed/trading_activity_models.RDS"
)
