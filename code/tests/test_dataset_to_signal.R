# Test that dataset_to_signal() in 2a_CompustatToLongshort.R matches the dplyr
# implementation it replaced, for every signal form.
#
# How to run: from code/, run
#   Rscript tests/test_dataset_to_signal.R
# Inputs: 2a_CompustatToLongshort.R (its function definitions only; no data files).
# Outputs: none; exits nonzero on failure.

suppressMessages({
  library(data.table)
  library(dplyr)
})

# Define 2a's functions without running the script: evaluate the lines before
# its first top-level statement.
src <- readLines("2a_CompustatToLongshort.R")
eval(parse(text = src[seq_len(which(src == "tic = Sys.time()")[1] - 1)]))

# The dplyr implementation, as of commit ecac9e0.
reference_signal <- function(form, dt) {
  lag_by_permno <- function(dt, f) {
    dt %>% arrange(permno, ret_yearm) %>% group_by(permno) %>%
      mutate(out = f(v1, v2)) %>% ungroup() %>% pull(out)
  }
  switch(form,
    'v1/v2' = dt$v1 / dt$v2,
    'diff(v1/v2)' = lag_by_permno(dt, function(v1, v2) {
      tmp <- v1 / v2; tmp - lag(tmp, 12) }),
    'pdiff(v1/v2)' = lag_by_permno(dt, function(v1, v2) {
      tmp <- v1 / v2; 100 * (tmp - lag(tmp, 12)) / lag(tmp, 12) }),
    'diff(v1)/lag(v2)' = lag_by_permno(dt, function(v1, v2) {
      (v1 - lag(v1, 12)) / lag(v2, 12) }),
    'pdiff(v1)-pdiff(v2)' = lag_by_permno(dt, function(v1, v2) {
      100 * (v1 - lag(v1, 12)) / lag(v1, 12) -
        100 * (v2 - lag(v2, 12)) / lag(v2, 12) }),
    'pdiff(v1)' = lag_by_permno(dt, function(v1, v2) {
      100 * (v1 - lag(v1, 12)) / lag(v1, 12) })
  )
}

# Fixture: permnos with histories shorter and longer than 12 months, sorted by
# permno and month, with missing values, zeros (division by zero), and
# negatives.
set.seed(11)
nmonth <- c(5, 12, 13, 30, 60)
dt <- rbindlist(lapply(seq_along(nmonth), function(i) data.table(
  permno = 10000L + i, ret_yearm = 1990 + (seq_len(nmonth[i]) - 1) / 12
)))
dt[, v1 := round(rnorm(.N, 5, 5))]
dt[, v2 := round(rnorm(.N, 5, 5))]
dt[sample(.N, 15), v1 := NA]
dt[sample(.N, 15), v2 := NA]
stopifnot(any(dt$v1 == 0, na.rm = TRUE), any(dt$v2 == 0, na.rm = TRUE))

forms <- c('v1/v2', 'diff(v1/v2)', 'pdiff(v1/v2)', 'diff(v1)/lag(v2)',
           'pdiff(v1)-pdiff(v2)', 'pdiff(v1)')
for (form in forms) {
  new <- dataset_to_signal(form, permno = dt$permno, v1 = dt$v1, v2 = dt$v2)
  old <- reference_signal(form, as_tibble(dt))
  if (!identical(new, old)) stop("dataset_to_signal differs for form ", form)
}
# One-variable form without v2
stopifnot(identical(dataset_to_signal('pdiff(v1)', dt$permno, dt$v1),
                    reference_signal('pdiff(v1)', as_tibble(dt))))

cat("test_dataset_to_signal: all", length(forms), "forms match\n")
