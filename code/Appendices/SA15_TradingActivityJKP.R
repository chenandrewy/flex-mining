# McLean-Pontiff (2016, Table VI) style trading-activity regressions for the
# published predictors, with the Chen-Zimmermann (CZ) signals and with the
# Jensen-Kelly-Pedersen (JKP) signals in their place. The regression is the
# published-predictor column of S3c_TradingActivityModels.R, unchanged:
#   y ~ postSample + postPub | pubname (+ calendarDate), clustered by
#   pubname and calendarDate, additive dummies, sample from sampstart on,
#   fixed effects per outcome from trading_activity_outcomes.
# Columns:
#   CZ            2d_PublishedTradingActivity.R (the CZ predictors and legs)
#   JKP           2e_JKPPublishedTradingActivity.R
#   JKP, CZ-matched  the JKP characteristics that match a CZ predictor in the
#                 JKP-CZ crosswalk
#   CZ, JKP-matched  the CZ predictors those characteristics match: the same
#                 predictors as the previous column, built from CZ's signals.
#                 The two matched columns separate construction from the
#                 predictor set.
#
# How to run: from code/, Rscript Appendices/SA15_TradingActivityJKP.R (~1 min).
# Inputs:  ../Data/Processed/PublishedTradingActivity.RDS (2d),
#          ../Data/Processed/czsum_allpredictors.RDS (1_Download_and_Clean.R),
#          ../Data/Processed/JKPPublishedTradingActivity.RDS (2e)
# Outputs: ../Data/Processed/trading_activity_jkp_models.csv (every
#          library x leg rule x outcome x fixed-effect choice; total_post_pub
#          = post_sample + post_pub, comparable to MP's post-publication
#          coefficient),
#          ../Results/Table_TradingActivityJKP_<leg rule>.tex (default FE)

rm(list = ls())
source("0_Environment.R")
source("helpers/trading_activity.R")

cz_path <- "../Data/Processed/PublishedTradingActivity.RDS"
jkp_path <- "../Data/Processed/JKPPublishedTradingActivity.RDS"
czsum_path <- "../Data/Processed/czsum_allpredictors.RDS"
require_files(c(cz_path, jkp_path, czsum_path), "JKP trading-activity regressions",
              "Run 2d_PublishedTradingActivity.R and 2e_JKPPublishedTradingActivity.R first.")
out_dir <- "../Results"
dir.create(out_dir, showWarnings = FALSE)

cz <- readRDS(cz_path)
jkp <- readRDS(jkp_path)
czsum <- as.data.table(readRDS(czsum_path))

outcomes <- trading_activity_outcomes

# Predictor-month panels with dates --------------------------------------------

cz_dates <- czsum[, .(pubname = signalname, sampstart, sampend, pubdate)]
jkp_dates <- jkp$settings[, .(pubname, sampstart, sampend, pubdate)]
matched <- jkp$settings[
  selected == TRUE & !is.na(cz_signalname) & cz_category %in% "Predictor",
  .(pubname, cz_signalname)
]
jkp_matched <- matched$pubname

panels <- list(
  CZ = merge(cz$activity, cz_dates, by = "pubname"),
  JKP = merge(jkp$activity, jkp_dates, by = "pubname")
)
panels[["JKP, CZ-matched"]] <- panels$JKP[pubname %in% jkp_matched]
panels[["CZ, JKP-matched"]] <- panels$CZ[pubname %in% matched$cz_signalname]
# Matched sets side by side.
panels <- panels[c("CZ", "CZ, JKP-matched", "JKP, CZ-matched", "JKP")]
stopifnot(
  uniqueN(panels$CZ$pubname) == uniqueN(cz$activity$pubname),
  uniqueN(panels$JKP$pubname) == uniqueN(jkp$activity$pubname)
)

# S3c's build_reg_panel() for the published column.
build_reg_panel <- function(panel, rule, outcome) {
  x <- panel[leg_rule == rule]
  x[, calendarDate := as.yearmon(as.character(yyyymm), "%Y%m")]
  x <- x[, .(
    pubname, calendarDate, sampstart, sampend, pubdate,
    pub = get(outcome),
    postSample = ifelse(calendarDate >= sampend, 1, 0),
    postPub = ifelse(calendarDate >= pubdate, 1, 0)
  )]
  x[calendarDate >= sampstart & complete.cases(pub)]
}

# S3c's fit_outcome().
fit_outcome <- function(data, time_fe) {
  fixed_effects <- if (time_fe) "pubname + calendarDate" else "pubname"
  fit <- fixest::feols(
    stats::as.formula(paste0("pub ~ postSample + postPub | ", fixed_effects)),
    data = data, cluster = ~pubname + calendarDate, notes = FALSE
  )
  ct <- fixest::coeftable(fit)
  # The total change after publication, post_sample + post_pub, is MP's
  # post-publication coefficient (their dummies do not overlap). Its SE comes
  # from the same clustered covariance matrix.
  v <- stats::vcov(fit)[c("postSample", "postPub"), c("postSample", "postPub")]
  data.table(
    post_sample = ct["postSample", "Estimate"],
    post_sample_se = ct["postSample", "Std. Error"],
    post_pub = ct["postPub", "Estimate"],
    post_pub_se = ct["postPub", "Std. Error"],
    total_post_pub = sum(ct[c("postSample", "postPub"), "Estimate"]),
    total_post_pub_se = sqrt(sum(v)),
    wr2 = as.numeric(fixest::fitstat(fit, "wr2")$wr2),
    observations = stats::nobs(fit),
    signals = uniqueN(data$pubname),
    signals_post_sample = data[postSample == 1, uniqueN(pubname)],
    signals_post_pub = data[postPub == 1, uniqueN(pubname)],
    first_month = as.character(min(data$calendarDate)),
    last_month = as.character(max(data$calendarDate))
  )
}

results <- rbindlist(lapply(names(panels), function(library_name) {
  rbindlist(lapply(c("original", "categories", "deciles"), function(rule) {
    rbindlist(lapply(names(outcomes), function(outcome) {
      data <- build_reg_panel(panels[[library_name]], rule, outcome)
      if (nrow(data) == 0L || uniqueN(data$pubname) < 2L) return(NULL)
      rbindlist(lapply(c(TRUE, FALSE), function(time_fe) {
        cbind(
          data.table(library = library_name, leg_rule = rule, outcome = outcome,
                     time_fe = time_fe,
                     default_fe = time_fe == outcomes[[outcome]]$time_fe),
          fit_outcome(data, time_fe)
        )
      }))
    }))
  }))
}))
fwrite(results, "../Data/Processed/trading_activity_jkp_models.csv")

# TeX tables: one per leg rule, default fixed effects --------------------------

fmt <- function(x) {
  sub("\\.$", "", formatC(signif(x, 3), format = "fg", flag = "#", digits = 3))
}
fmt3 <- function(x) formatC(x, format = "f", digits = 3)
fmt_count <- function(x) formatC(x, format = "d", big.mark = ",")
table_row <- function(label, cells) paste0(label, " & ", paste(cells, collapse = " & "), " \\\\")

write_table <- function(rule_name) {
  columns <- names(panels)
  lines <- c(
    "% GENERATED by code/Appendices/SA15_TradingActivityJKP.R -- do not hand-edit",
    paste0("\\begin{tabular}{l", strrep("c", length(columns)), "}"),
    "\\toprule",
    table_row("", columns),
    table_row("", paste0("(", seq_along(columns), ")")),
    "\\midrule"
  )
  for (o in names(outcomes)) {
    r <- results[leg_rule == rule_name & outcome == o & default_fe == TRUE]
    r <- r[match(columns, library)]
    lines <- c(
      lines,
      paste0("\\multicolumn{", length(columns) + 1, "}{l}{\\textit{",
             outcomes[[o]]$label, "}} \\\\"),
      table_row("Post-Sample", fmt(r$post_sample)),
      table_row("SE", paste0("(", fmt(r$post_sample_se), ")")),
      table_row("Post-Pub (Add'l)", fmt(r$post_pub)),
      table_row("SE", paste0("(", fmt(r$post_pub_se), ")")),
      table_row("Total Post-Pub", fmt(r$total_post_pub)),
      table_row("SE", paste0("(", fmt(r$total_post_pub_se), ")")),
      table_row("Within R\\textsuperscript{2}", fmt3(r$wr2)),
      table_row("Observations", fmt_count(r$observations)),
      table_row("Signals", fmt_count(r$signals)),
      table_row("Time F.E.", ifelse(r$time_fe, "Yes", "No")),
      "\\addlinespace"
    )
  }
  lines <- c(lines, table_row("Predictor F.E.", rep("Yes", length(columns))),
             "\\bottomrule", "\\end{tabular}")
  path <- file.path(out_dir, paste0("Table_TradingActivityJKP_", rule_name, ".tex"))
  writeLines(lines, path)
  path
}

for (rule in unique(results$leg_rule)) cat("Wrote", write_table(rule), "\n")

print(results[default_fe == TRUE, .(
  library, leg_rule, outcome,
  S = signif(post_sample, 3), S_se = signif(post_sample_se, 2),
  P = signif(post_pub, 3), P_se = signif(post_pub_se, 2),
  obs = observations, signals
)][order(leg_rule, outcome, library)])
