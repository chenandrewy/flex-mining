# Render the trading-activity regression table from the cached models.
#
# How to run: normally run through S3_Learning.R from code/.
# Inputs:  ../Data/Processed/trading_activity_models.RDS (S3c_TradingActivityModels.R)
# Outputs: ../Results/Table_TradingActivity.tex
#
# One column per outcome (variance, trading volume, dollar volume, short minus
# long short interest) and one panel per left-hand side (published predictors,
# matched data-mined benchmark, published minus data-mined). The layout follows
# S3b_MPStyleDecayTables.R.

source("0_Environment.R")

# An override permits render-only validation without touching ../Results.
output_dir <- Sys.getenv("MP_TABLE_OUTPUT_DIR", unset = "../Results")
dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)

cache_path <- "../Data/Processed/trading_activity_models.RDS"
if (!file.exists(cache_path)) {
  stop("Missing trading-activity model cache: ", cache_path,
       ". Run S3c_TradingActivityModels.R first.")
}
cache <- readRDS(cache_path)
outcome_names <- c("log_var", "log_vol", "log_dolvol", "si")
stopifnot(
  all(outcome_names %in% names(cache$models)),
  !is.null(cache$metadata$pair_fingerprint_sha256)
)

# Three significant digits, retaining meaningful trailing zeros (as in S3b).
fmt <- function(x) {
  sub("\\.$", "", formatC(signif(x, 3), format = "fg", flag = "#", digits = 3))
}
fmt3 <- function(x) formatC(x, format = "f", digits = 3)

make_trading_activity_table <- function(models, outcome_info, file) {
  n_columns <- length(models)
  cells <- function(lhs) {
    vapply(models, function(by_spec) {
      fit <- by_spec$baseline[[lhs]]
      ct <- fixest::coeftable(fit)
      c(
        ps = fmt(ct["postSample", "Estimate"]),
        ps_se = paste0("(", fmt(ct["postSample", "Std. Error"]), ")"),
        pp = fmt(ct["postPub", "Estimate"]),
        pp_se = paste0("(", fmt(ct["postPub", "Std. Error"]), ")"),
        wr2 = fmt3(as.numeric(fixest::fitstat(fit, "wr2")$wr2))
      )
    }, character(5))
  }
  row <- function(label, values) {
    paste0(
      "   ", format(label, width = 16), " & ",
      paste(values, collapse = " & "), " \\\\"
    )
  }
  panel <- function(title, lhs) {
    x <- cells(lhs)
    c(
      paste0("   \\multicolumn{", n_columns + 1, "}{l}{\\textit{", title, "}} \\\\"),
      row("Post-Sample", x["ps", ]), row("SE", x["ps_se", ]),
      row("Post-Pub (Add'l)", x["pp", ]), row("SE", x["pp_se", ]),
      row("Within R$^2$", x["wr2", ])
    )
  }
  count <- function(key) {
    vapply(outcome_info, function(info) {
      formatC(info[[key]], format = "d", big.mark = ",")
    }, character(1))
  }
  time_fe <- vapply(outcome_info, function(info) {
    if (info$baseline_time_fe) "Yes" else "No"
  }, character(1))

  lines <- c(
    "% GENERATED -- do not hand-edit (S3d_TradingActivityTables.R).",
    "\\begingroup", "\\setlength{\\tabcolsep}{0.9ex}%", "\\centering",
    paste0("\\begin{tabular}{l", strrep("c", n_columns), "}"), "   \\toprule",
    row("", c("", "Trading", "Dollar", "Short $-$ Long")),
    row("", c("Variance", "Volume", "Volume", "Short Interest")),
    row("", paste0("(", seq_len(n_columns), ")")),
    "   \\midrule",
    panel("(a) Published predictors", "pub"),
    paste0("   ", "\\\\"),
    panel("(b) Matched data-mined benchmark", "dm"),
    paste0("   ", "\\\\"),
    panel("(c) Published minus data-mined", "diff"),
    "   \\midrule",
    row("Observations", count("observation_count")),
    row("Signals", count("predictor_count")),
    row("Predictor F.E.", rep("Yes", n_columns)),
    row("Time F.E.", time_fe),
    "   \\bottomrule", "\\end{tabular}", "\\par\\endgroup"
  )

  dir.create(dirname(file), recursive = TRUE, showWarnings = FALSE)
  writeLines(lines, file)
  message("Wrote ", file)
}

make_trading_activity_table(
  cache$models[outcome_names],
  cache$metadata$outcomes[outcome_names],
  file.path(output_dir, "Table_TradingActivity.tex")
)
