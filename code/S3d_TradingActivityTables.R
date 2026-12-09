# Render the trading-activity regression tables from the cached results.
#
# How to run: normally run through S3_Learning.R from code/.
# Inputs:  ../Data/Processed/trading_activity_models.RDS (S3c_TradingActivityModels.R)
# Outputs: under ../Results
#   Table_TradingActivityPanels.tex
#     One panel per row of `panel_table` below; columns (1) academic
#     predictors, (2) the data mining benchmark (|t| > 2), (3) the
#     uncorrelated data mining benchmark, (4) academic minus uncorrelated data
#     mining.
#   Table_TradingActivity<Benchmark><LegRule>.tex, one per specification in S3c
#     One column per outcome; panels for published predictors, data-mined
#     benchmark, and published minus data-mined.
#       Benchmark  "" (matched and uncorrelated) or "Broad" (|t| > 2 and
#                  uncorrelated)
#       LegRule    "" (deciles for every predictor), "_Continuous"
#                  (continuous predictors only), "_Categories" (highest
#                  against lowest value for discrete predictors), or
#                  "_Original" (the original paper's filter and quantile)
#
# The layout follows S3b_MPStyleDecayTables.R.

source("0_Environment.R")

# Options -----------------------------------------------------------------
# Outcomes saved upstream (the script lists them if one is missing):
#   "log_var", "log_vol", "log_dolvol", "si", and "vol_ls" once chapter 2 has
#   been rerun.

# Table_TradingActivityPanels.tex: one panel per row, in this order. S3c
# estimates every outcome with and without time fixed effects, so an outcome
# can appear twice, once with each.
panel_table <- tribble(
  ~outcome,     ~time_fe,
  "log_var",    TRUE,
  "log_vol",    TRUE,
  "log_dolvol", TRUE,
  "si",         FALSE
)
# Its sample: the broad benchmark with one of the published-leg rules
# "broad_Deciles", "broad_Continuous", "broad_Categories", "broad_Original"
# (see S3c).
panel_table_sample <- "broad_Original"

# The other tables: one column per outcome, in this order, each with its
# default fixed effects (time_fe in trading_activity_outcomes).
outcomes <- c("log_var", "log_vol", "log_dolvol", "si")

# An override permits render-only validation without touching ../Results.
output_dir <- Sys.getenv("MP_TABLE_OUTPUT_DIR", unset = "../Results")
dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)

cache_path <- "../Data/Processed/trading_activity_models.RDS"
require_files(
  cache_path, "trading-activity model cache",
  "Run S3c_TradingActivityModels.R first."
)
cache <- readRDS(cache_path)
saved_outcomes <- names(cache$models[[1]])
wanted_outcomes <- union(outcomes, panel_table$outcome)
if (!all(wanted_outcomes %in% saved_outcomes)) {
  stop(
    "Outcome(s) not in the model cache: ",
    paste(setdiff(wanted_outcomes, saved_outcomes), collapse = ", "),
    ". Available: ", paste(saved_outcomes, collapse = ", "), "."
  )
}
if (!grepl("^broad_", panel_table_sample) ||
    !panel_table_sample %in% names(cache$models)) {
  stop("panel_table_sample must be one of the broad specifications in S3c.")
}

# The fits of one outcome in one specification under one fixed-effect choice,
# and the matching sample description.
fits_of <- function(spec_name, outcome, time_fe) {
  cache$models[[spec_name]][[outcome]][[if (time_fe) "time_fe" else "no_time_fe"]]
}
info_of <- function(spec_name, outcome, time_fe) {
  c(cache$metadata$outcomes[[spec_name]][[outcome]], list(time_fe = time_fe))
}

# Three significant digits, retaining meaningful trailing zeros (as in S3b).
fmt <- function(x) {
  sub("\\.$", "", formatC(signif(x, 3), format = "fg", flag = "#", digits = 3))
}
fmt3 <- function(x) formatC(x, format = "f", digits = 3)
fmt_count <- function(x) formatC(x, format = "d", big.mark = ",")

# Table cells of one fit.
fit_cells <- function(fit) {
  ct <- fit$coeftable
  c(
    ps = fmt(ct["postSample", "Estimate"]),
    ps_se = paste0("(", fmt(ct["postSample", "Std. Error"]), ")"),
    pp = fmt(ct["postPub", "Estimate"]),
    pp_se = paste0("(", fmt(ct["postPub", "Std. Error"]), ")"),
    wr2 = fmt3(fit$wr2)
  )
}
table_row <- function(label, values) {
  paste0(
    "   ", format(label, width = 16), " & ",
    paste(values, collapse = " & "), " \\\\"
  )
}
coefficient_rows <- function(cells) {
  c(
    table_row("Post-Sample", cells["ps", ]), table_row("SE", cells["ps_se", ]),
    table_row("Post-Pub (Add'l)", cells["pp", ]), table_row("SE", cells["pp_se", ])
  )
}
write_table <- function(body, n_columns, file) {
  lines <- c(
    "% GENERATED -- do not hand-edit (S3d_TradingActivityTables.R).",
    "\\begingroup", "\\setlength{\\tabcolsep}{0.9ex}%", "\\centering",
    paste0("\\begin{tabular}{l", strrep("c", n_columns), "}"), "   \\toprule",
    body,
    "   \\bottomrule", "\\end{tabular}", "\\par\\endgroup"
  )
  dir.create(dirname(file), recursive = TRUE, showWarnings = FALSE)
  writeLines(lines, file)
  message("Wrote ", file)
}

# One panel per outcome, one column per left-hand side. `models` holds the
# fits by left-hand side for each panel, `outcome_info` its description.
make_outcome_panel_table <- function(models, outcome_info, file) {
  columns <- c(
    pub = "Academic", dmall = "Data Mining", dm = "Data Mining (Uncorr)",
    diff = "Academic Minus Data Mining (Uncorr)"
  )
  panels <- unlist(lapply(seq_along(models), function(i) {
    info <- outcome_info[[i]]
    cells <- vapply(models[[i]][names(columns)], fit_cells, character(5))
    c(
      if (i > 1) paste0("   ", "\\\\"),
      paste0(
        "   \\multicolumn{", length(columns) + 1, "}{l}{\\textit{(",
        letters[i], ") ", info$label, "}} \\\\"
      ),
      coefficient_rows(cells),
      table_row("Within R$^2$", cells["wr2", ]),
      table_row("Observations", rep(fmt_count(info$observation_count), length(columns))),
      table_row("Signals", rep(fmt_count(info$predictor_count), length(columns))),
      table_row("Time F.E.", rep(if (info$time_fe) "Yes" else "No", length(columns)))
    )
  }))
  body <- c(
    table_row("", columns),
    table_row("", paste0("(", seq_along(columns), ")")),
    "   \\midrule",
    panels,
    "   \\midrule",
    table_row("Predictor F.E.", rep("Yes", length(columns)))
  )
  write_table(body, length(columns), file)
}

# One column per outcome, one panel per left-hand side.
make_lhs_panel_table <- function(models, outcome_info, dm_label, file) {
  n_columns <- length(models)
  panel <- function(title, lhs) {
    cells <- vapply(models, function(fits) fit_cells(fits[[lhs]]), character(5))
    c(
      paste0("   \\multicolumn{", n_columns + 1, "}{l}{\\textit{", title, "}} \\\\"),
      coefficient_rows(cells),
      table_row("Within R$^2$", cells["wr2", ])
    )
  }
  info <- function(key) sapply(outcome_info, function(x) x[[key]])
  body <- c(
    table_row("", info("label")),
    table_row("", paste0("(", seq_len(n_columns), ")")),
    "   \\midrule",
    panel("(a) Published predictors", "pub"),
    paste0("   ", "\\\\"),
    panel(paste0("(b) ", dm_label), "dm"),
    paste0("   ", "\\\\"),
    panel("(c) Published minus data-mined", "diff"),
    "   \\midrule",
    table_row("Observations", fmt_count(info("observation_count"))),
    table_row("Signals", fmt_count(info("predictor_count"))),
    table_row("Predictor F.E.", rep("Yes", n_columns)),
    table_row("Time F.E.", ifelse(info("time_fe"), "Yes", "No"))
  )
  write_table(body, n_columns, file)
}

make_outcome_panel_table(
  Map(fits_of, panel_table_sample, panel_table$outcome, panel_table$time_fe),
  Map(info_of, panel_table_sample, panel_table$outcome, panel_table$time_fe),
  file.path(output_dir, "Table_TradingActivityPanels.tex")
)

benchmark_labels <- list(
  matched = list(file = "", dm = "Matched data-mined benchmark"),
  broad = list(file = "Broad", dm = "Data-mined benchmark ($|t|>2$, uncorrelated)")
)
leg_rule_files <- c(
  Deciles = "", Continuous = "_Continuous", Categories = "_Categories",
  Original = "_Original"
)

for (spec_name in names(cache$models)) {
  spec <- cache$metadata$specs[[spec_name]]
  label <- benchmark_labels[[spec$benchmark]]
  default_time_fe <- vapply(
    cache$metadata$outcomes[[spec_name]][outcomes],
    function(x) x$default_time_fe, logical(1)
  )
  make_lhs_panel_table(
    Map(fits_of, spec_name, outcomes, default_time_fe),
    Map(info_of, spec_name, outcomes, default_time_fe),
    dm_label = label$dm,
    file = file.path(output_dir, paste0(
      "Table_TradingActivity", label$file, leg_rule_files[[spec$leg_rule]], ".tex"
    ))
  )
}
