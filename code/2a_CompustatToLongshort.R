# Construct the Compustat long-short strategy universe.
#
# How to run: normally run through 2_DataMining.R from the flex-mining/
#   working directory; it can also be run directly with Rscript.
# Inputs:  cleaned Compustat and CRSP files (../Data/Raw). Valid-denominator
#          metadata is derived in memory here (see derive_valid_denoms).
#          ../Data/Raw/CZSignals.parquet, for short interest.
# Outputs: ../Data/Processed/<dataVersion> LongShort.RData
#          ../Data/Processed/<dataVersion> TradingActivity.RDS (trading activity
#          of the stocks in each signal's extreme portfolios, by month)
#          ../Data/tmpAllDat.fst and ../Data/make_many_ls.log (temporary/progress)
#          ../Data/tmp2a_chunks/ (per-chunk results, kept after the run and
#          overwritten by the next one; never deleted, see run_chunk)
#
# If the run stops during the signal loop (a crash, or a failed chunk), rerun
# with globalSettings$compute$prep_data = FALSE: chunks this run already saved
# in ../Data/tmp2a_chunks/ are reused and only the others are computed.

source("0_Environment.R")
source("helpers/trading_activity.R")

make_signal_list = function(signal_form, xvars, scale_vars, validDenoms = NULL) {

  #' @param xvars Unique names of variables used for creating strategies
  #' @param scale_vars Scaling variables used in ratios (or NULL for unrestricted)
  #' @param validDenoms Dataset of valid denominator for each combination of signals (from derive_valid_denoms())

  # make list of all possible xused combinations
  tmp = expand.grid(signal_form = signal_form,
                    v1 = xvars,
                    v2 = scale_vars, stringsAsFactors = FALSE) %>%
    as_tibble()

  # Remove v1=v2 for functions where this does not make sense
  # and remove inverse  (e.g. keep only v1/v2 not v2/v1)
  if (!is.null(validDenoms)) {  # new version that removes based on non-zero freq in denominator

    tmp = tmp %>%
      # paste name alphabetically
      mutate(combName = ifelse(v1 < v2, paste(v1, v2, sep='|'),
                               paste(v2, v1, sep='|')) %>% as.character()) %>%
      left_join(validDenoms)  %>%
      mutate(keep = case_when(
        # Keep all growth rate signals
        signal_form  %in% c('diff(v1)/lag(v2)') ~ 1,
        # For ratio signals, keep version with more non-zeros in denominator
        !(v1 %in% scale_vars) ~ 1,
        v1 %in% scale_vars & v2 == denom ~ 1,
        TRUE ~ 0
      )) %>%
      filter(keep == 1) %>%
      select(signal_form, v1, v2)

  } else {  # old version that just removes alphabetically

    tmp = tmp %>%
      mutate(keep = case_when(
        signal_form  %in% c('diff(v1)/lag(v2)') ~ 1,
        # For ratio signals
        v1 %in% scale_vars & v1<= v2 ~ 0,
        TRUE ~ 1)
      ) %>%
      filter(keep == 1) %>%
      select(-keep)
  }

  # remove v2 for signal_forms that use only 1 variable
  tmp = tmp %>%
    mutate(v2 = if_else(signal_form %in% c('pdiff(v1)'), NA_character_, v2)) %>%
    arrange(signal_form, v1, v2) %>%
    distinct(signal_form, v1, v2, .keep_all = T)

  # # sample from full list
  # signalnum = min(signalnum, nrow(tmp))
  # tmp = tmp %>% sample_n(signalnum)

  # clean up
  tmp = tmp %>%
    arrange(across(everything())) %>%
    mutate(signalid = row_number()) %>%
    select(signalid, everything())

  return(tmp)
}

# Derive valid-denominator metadata in memory from raw Compustat.
# Formerly the standalone 1a_ValidDenoms.R, which round-tripped the results
# through DataIntermediate CSVs. 2a is the only consumer, so it is kept in
# memory here: the metadata always matches the raw vintage 2a is mining, and
# there is no regenerable artifact to fall out of sync (~2 min to compute).
#
#' @param comp0 Raw annual Compustat (../Data/Raw/CompustatAnnual.RData).
#' @param keepnames Accounting/CRSP variable names to retain (numer + denom).
#' @return list(freq_obs, validDenoms): 1963 non-missing frequencies used for
#'   denominator eligibility, and the preferred denominator for each variable
#'   pair (the variable with more non-missing obs in the first year both appear).
derive_valid_denoms = function(comp0, keepnames) {

  # fraction of first-per-gvkey rows that are present and non-zero, by year
  year_freq = function(yy) {
    comp0 %>%
      filter(year(datadate) == yy, !is.na(permno)) %>%
      arrange(gvkey, datadate) %>%
      group_by(gvkey) %>%
      filter(row_number() == 1) %>%
      ungroup() %>%
      summarise(across(everything(),
                       function(x) sum(!is.na(x) & x != 0) / length(x))) %>%
      pivot_longer(cols = everything(), names_to = 'name', values_to = 'freq_obs')
  }

  # 1963 frequencies: denominator eligibility screen
  freq_obs = year_freq(1963) %>%
    transmute(name, freq_obs_1963 = freq_obs) %>%
    filter(name %in% keepnames) %>%
    arrange(-freq_obs_1963)

  # annual frequencies for every year, long form
  fobs_list_annual = lapply(1963:max(year(comp0$datadate)), function(yy) {
    year_freq(yy) %>% mutate(year = yy)
  }) %>%
    bind_rows() %>%
    filter(name %in% keepnames)

  # for each ordered variable pair, in the first year both are non-missing,
  # the denominator is whichever has more non-missing obs (ties: alphabetical)
  validDenoms = fobs_list_annual %>%
    full_join(fobs_list_annual, by = 'year', relationship = 'many-to-many') %>%
    filter(name.x != name.y) %>%
    filter(freq_obs.x > 0, freq_obs.y > 0) %>%
    group_by(name.x, name.y) %>%
    filter(row_number() == 1) %>%
    ungroup() %>%
    mutate(combName = ifelse(name.x < name.y, paste(name.x, name.y, sep = '|'),
                             paste(name.y, name.x, sep = '|')) %>% as.character()) %>%
    mutate(denom = ifelse(freq_obs.x > freq_obs.y |
                            (freq_obs.x == freq_obs.y & name.x < name.y),
                          name.x, name.y)) %>%
    select(combName, year, denom) %>%
    distinct()

  list(freq_obs = freq_obs, validDenoms = validDenoms)
}


# Value 12 rows earlier for the same permno, NA if that row belongs to another
# permno (or does not exist). Rows must be sorted by permno and ret_yearm, so
# 12 rows earlier is 12 months earlier, as in dplyr's group_by(permno) %>%
# lag(x, 12) on sorted data.
lag12_by_permno = function(x, permno) {
  out = data.table::shift(x, 12)
  out[is.na(data.table::shift(permno, 12)) | data.table::shift(permno, 12) != permno] = NA
  out
}

# Turn one or two accounting variables into a signal.
#
#' @param form one of the signal forms below.
#' @param permno,v1,v2 column vectors in tmpAllDat.fst row order (sorted by
#'   permno and ret_yearm; load_base_columns checks this). v2 is ignored by the
#'   one-variable forms.
#' @return the signal, one value per row.
dataset_to_signal = function(form, permno, v1, v2 = NULL){

  stopifnot("form must be one of ratio, ratioChange, ratioChangePct,
            levelChangePct, levelChangeScaled, levelsChangePct_Change, noise" =
              form %in% c('v1/v2', 'diff(v1/v2)', 'pdiff(v1/v2)',
                          'pdiff(v1)', 'diff(v1)/lag(v2)', 'pdiff(v1)-pdiff(v2)', 'noise'))

  lag12 = function(x) lag12_by_permno(x, permno)
  pct_change = function(x) { x_lag = lag12(x); 100*(x - x_lag)/x_lag }

  if (form == 'v1/v2'){
    v1/v2
  } else if (form == 'diff(v1/v2)') {
    ratio = v1/v2
    ratio - lag12(ratio)
  } else if (form == 'pdiff(v1/v2)') {
    pct_change(v1/v2)
  } else if (form == 'diff(v1)/lag(v2)') {
    (v1 - lag12(v1))/lag12(v2)
  } else if (form == 'pdiff(v1)-pdiff(v2)') {
    pct_change(v1) - pct_change(v2)
  } else if (form == 'pdiff(v1)') {
    pct_change(v1)
  } else if (form == 'noise'){
    # pure noise
    runif(length(permno))
  } # end if form

} # end dataset_to_signal




# Columns of tmpAllDat.fst that every signal uses: identifiers, the holding-
# month return and market equity, and the holding-month trading-activity traits.
# Each worker reads them once (load_base_columns); a signal then reads only its
# own one or two accounting variables.
base_columns = c('permno', 'ret_yearm', 'ret', 'me_monthly',
                 'yyyymm', 'var', 'vol', 'dolvol', 'shortint')

load_base_columns = function() {
  base = setDT(fst::read_fst('../Data/tmpAllDat.fst', columns = base_columns))
  base[, ret_yearm := as.yearmon(ret_yearm)]
  # dataset_to_signal lags by rows, which is lagging by months only if the
  # rows are sorted by permno and month (the merge that writes the file sorts them)
  stopifnot(!is.unsorted(base$permno),
            base[, !is.unsorted(ret_yearm, strictly = TRUE), by = permno]$V1)
  base[]
}

# Long-short returns of one signal's extreme portfolios for one stock weight.
#
# legs: the stocks in the two extreme groups, with leg = 'long' or 'short'
# (assign_extreme_legs() in helpers/trading_activity.R). The groups follow
# LingLing Zheng's SAS code (email, 2023 01): proc rank with group output and
# ties = min, see
# https://blogs.sas.com/content/sgf/2019/07/19/how-the-rank-procedure-calculates-ranks-with-groups-and-ties/
# Returns NULL if either leg is empty in every month.
legs_to_ls = function(legs, sweight) {

  # sweight is zero if data is missing
  if (sweight == 'ew'){
    weight = !is.na(legs$ret)
  } else if (sweight == 'vw'){
    weight = legs$me_monthly
    weight[is.na(weight)] = 0
  }

  port = legs[, .(yearm = ret_yearm, leg, ret, weight = weight)][
    , .(ret = weighted.mean(ret, weight, na.rm = TRUE), nstock = .N),
    keyby = .(yearm, leg)]

  long = port[leg == 'long', .(yearm, ret_long = ret, nstock_long = nstock)]
  short = port[leg == 'short', .(yearm, ret_short = ret, nstock_short = nstock)]
  if (nrow(short) == 0){
    print('No short portfolios, returning empty tibble')
    return(NULL)
  }
  if (nrow(long) == 0){
    print('No long portfolios, returning empty tibble')
    return(NULL)
  }

  # months in which both legs have a return
  ls = merge(long, short, by = 'yearm')[, ret := ret_long - ret_short][!is.na(ret)]
  ls[, .(yearm, ret, nstock_long, nstock_short)]
}

# Long-short returns and trading activity of one signal.
#
#' @param signal_cur one row of signal_list.
#' @param base the columns in base_columns, in tmpAllDat.fst row order (sorted
#'   by permno and ret_yearm, which dataset_to_signal relies on).
#' @return list(ret, activity): ret has yearm, ret, nstock_long, nstock_short,
#'   portid, signalid; activity is leg_trading_activity()'s output plus signalid.
make_one_ls = function(signal_cur, base){

  # the signal's own accounting variables, named v1 (and v2)
  vars = if (is.na(signal_cur$v2)) signal_cur$v1 else
    unique(c(signal_cur$v1, signal_cur$v2))
  xvars = fst::read_fst('../Data/tmpAllDat.fst', columns = vars)
  signal = dataset_to_signal(
    form = signal_cur$signal_form, permno = base$permno,
    v1 = xvars[[signal_cur$v1]],
    v2 = if (!is.na(signal_cur$v2)) xvars[[signal_cur$v2]]
  )
  rm(xvars)

  # rank once: the legs serve every stock weight and the trading activity
  keep = !is.na(signal) & !is.na(base$ret) & is.finite(signal)
  legs = base[keep]
  set(legs, j = 'signal', value = signal[keep])
  legs = assign_extreme_legs(legs, portnum = port_list$portnum[1])

  ret = rbindlist(lapply(seq_len(nrow(port_list)), function(porti) {
    out = legs_to_ls(legs, sweight = port_list$sweight[porti])
    if (!is.null(out)) out[, portid := port_list$portid[porti]]
    out
  }))
  if (nrow(ret) > 0) ret[, signalid := signal_cur$signalid]

  activity = aggregate_legs(legs)
  activity[, signalid := signal_cur$signalid]

  list(ret = ret, activity = activity)
}

# A chunk file from this run (same run_id), or NULL if the file is missing,
# unreadable (a crash mid-write), or left by a run with other settings or data.
read_chunk = function(chunk_id){
  res = tryCatch(readRDS(chunk_path(chunk_id)), error = function(e) NULL)
  if (!is.list(res) || !identical(res$run_id, run_id)) return(NULL)
  res
}

# Long-short returns and trading activity of a chunk of signals, saved to
# chunk_dir. A chunk this run already saved is skipped, so a run that stops
# partway resumes where it left off. Errors are returned, not thrown, so one
# failed chunk does not stop the others.
#
# Chunk files are never deleted: a file from another run is overwritten in
# place. Deleting a folder of freshly written files on the Dropbox mount left
# stale online-only entries that blocked the next run (Dec 2026).
run_chunk = function(chunk_id){
  if (!is.null(read_chunk(chunk_id))) {
    return(list(chunk_id = chunk_id, error = NA_character_, reused = TRUE))
  }
  out = tryCatch({
    if (!exists('base_dat')) base_dat <<- load_base_columns()
    res = lapply(chunks[[chunk_id]], function(i) make_one_ls(signal_list[i, ], base_dat))
    res = list(run_id = run_id,
               ret = rbindlist(lapply(res, `[[`, 'ret')),
               activity = rbindlist(lapply(res, `[[`, 'activity')))
    saveRDS(res, chunk_path(chunk_id))
    NA_character_
  }, error = function(e) conditionMessage(e))

  min_elapsed = as.numeric(Sys.time() - tic_loop, units = 'mins')
  write(paste0(Sys.time(), ' chunk ', chunk_id, ' of ', length(chunks),
               if (is.na(out)) ' done' else paste0(' FAILED: ', out),
               ', ', round(min_elapsed, 1), ' min elapsed'),
        '../Data/make_many_ls.log', append = TRUE)
  list(chunk_id = chunk_id, error = out, reused = FALSE)
}

tic = Sys.time()

# takes about 3 hours using 14 cores
# check Data/make_many_ls.log for progress

# Setup  ----------------------------------------------------------------
library(parallel)

threads_fst(1) # workers also set this, since fst runs inside each of them

## Output settings ----
user = list()

# name of output file (by default use time and date)
# user$name = Sys.time() %>% substr(1,17) 
# substr(user$name, 17,17) = 'm'
# substr(user$name, 14,14) = 'h'
user$name = globalSettings$universe$dataVersion

# signal choices
user$signal = list(
  signalnum = globalSettings$inclusion$signalnum
  , form    = globalSettings$universe$form
  , denom_min_fobs = globalSettings$universe$denom_min_fobs
)

# portfolio choices
user$port = list(
  longshort_form = globalSettings$universe$longshort_form
  , portnum = globalSettings$universe$portnum
  , sweight = globalSettings$universe$sweight 
  , trim    = globalSettings$universe$trim
)

# data basic choices
user$data = list(
  backfill_dropyears = globalSettings$universe$backfill_dropyears
  , reup_months     = globalSettings$universe$reup_months
  , data_avail_lag  = globalSettings$universe$data_avail_lag
  , toostale_months = globalSettings$universe$toostale_months   
  , delist_adj      = globalSettings$universe$delist_adj
  , crsp_filter     = globalSettings$universe$crsp_filter 
  , return_start    = globalSettings$universe$accounting_return_start
)

# debugging
debugset = list(
  prep_data   = globalSettings$compute$prep_data
  , num_cores = globalSettings$compute$num_cores
  , shortlist = globalSettings$compute$shortlist
)

## prep varlist ------------------------------------------------------------

numer_ok = readxl::read_excel('DataInput/Yan-Zheng-Compustat-Vars.xlsx') %>% 
  janitor::clean_names() %>% 
  filter(in_yz_table_a_1 == 1 | in_yz_table_a_2 == 1) %>% 
  mutate(name = tolower(acronym))

# Valid-denominator metadata, derived in memory from raw Compustat (see
# derive_valid_denoms above). comp0 stays loaded and is reused by the data-prep
# block below, so CompustatAnnual.RData is read only once.
comp0 = readRDS('../Data/Raw/CompustatAnnual.RData')
valid_denom_meta = derive_valid_denoms(
  comp0, keepnames = union(compnames$yz.numer, compnames$yz.denom)
)

denom_ok = valid_denom_meta$freq_obs %>%
  filter(freq_obs_1963 > user$signal$denom_min_fobs)

validDenoms = valid_denom_meta$validDenoms

if (debugset$shortlist == F){
  varlist = list(
    x1 = numer_ok$name
    , x2 = denom_ok$name
  )
} else {
  varlist = list(
    x1 = c('invt')
    , x2 = c('at')
  )  
}

varlist$xall = unique(c(varlist$x1, varlist$x2))

## prep lists of signals and ports ------------------------------------------

signal_list = make_signal_list(signal_form = user$signal$form,
                               xvars       = varlist$x1,
                               scale_vars  = varlist$x2,
                               validDenoms = validDenoms)

# port list
port_list = expand.grid(longshort_form = user$port$longshort_form, 
                        portnum = user$port$portnum, 
                        sweight = user$port$sweight,
                        trim = user$port$trim,
                        stringsAsFactors = FALSE) %>% 
  arrange(across(everything())) %>% 
  mutate(portid = row_number()) %>% 
  select(portid, everything())  

# the trading-activity measures are defined for one ranking of the stocks
# legs_to_ls implements only the extreme-portfolio form, without trimming
stopifnot(length(user$port$portnum) == 1, is.na(user$port$trim),
          all(user$port$longshort_form == 'ls_extremes'))

# sanity check
n1 = varlist$x1 %>% length()
n2 = varlist$x2 %>% length()

## Check user is OK ----
cat('\n\n\n\n\n\n\n\n\n')
cat('About to run:')
print(user$signal %>% t())
print(user$port %>% t())
print(user$data %>% t())
print(debugset %>% t())
print('number of signals is ')
print(nrow(signal_list))
print(n1 * n2 + (n1-n2)*n2 + choose(n2,2))
print(n1)
print(n2)
print(user$name) 
if (globalSettings$compute$interactive_mode) {
  keyin = readline('type q to abort')
  if (keyin == 'q') stop('stopping')
}


# Create big temp data ---------------------------------------------------------------
tic = Sys.time()

if (debugset$prep_data){  
  # do everything in data.table for efficiency  
  
  # safety delete
  file.remove('../Data/tmpAllDat.fst')
  
  # import and merge ===
  ## comp0 (raw annual Compustat) is already in memory from the
  ## valid-denominator step above; reuse it rather than re-reading the file.
  comp1 = copy(comp0 %>% select(all_of(varlist$xall), gvkey, permno, datayearm))
  
  #Yan and Zheng (2017): To mitigate a backfilling bias, we require that a firm be listed on Compustat for two years
  #before it is included in our sample (Fama and French 1993)
  setorder(comp1, gvkey, permno, datayearm)
  comp1[, years_on_comp := datayearm - min(datayearm), by = 'gvkey']
  comp1 = comp1[years_on_comp >= user$data$backfill_dropyears][, !c('years_on_comp')]
  
  # keep only if permno is ok (must be done after backfill adjustment)
  comp1 = comp1[!is.na(permno)]
  
  # lag signal, then keep around until signalyearm == datadate + toostale_months
  comp1[ , signalyearm := datayearm + user$data$data_avail_lag/12]
  
  comp2 = copy(comp1)
  for (lagi in (user$data$data_avail_lag+1):user$data$toostale_months){
    temp = copy(comp1)
    temp[ , signalyearm := datayearm + lagi/12]
    comp2 = rbind(comp2, temp)
  }
  
  # remove duplicate permno-signalyearm, keep most recent datayearm
  setorder(comp2, permno, signalyearm, -datayearm)
  comp2 = comp2[, head(.SD, 1), by = .(permno, signalyearm)]
  
  # enforce updating frequency (aka rebalancing) 
  comp2[
    , temp_month := as.numeric(12*(signalyearm %% 1)+1)
  ][
    , reup_id := if_else(temp_month %in% user$data$reup_months, 1, NA_real_)
  ][
    , (varlist$xall) := lapply(.SD, function(x) x*reup_id ), .SDcols = varlist$xall 
  ]
  
  # fill NA with most recent x by permno 
  #   this takes all the time
  setorder(comp2, permno, signalyearm, -datayearm)
  comp2[ , (varlist$xall) := nafill(.SD, 'locf'), by = .(permno, datayearm), .SDcols = varlist$xall]
  comp2[ , (c('temp_month', 'reup_id')) := NULL]
  
  # import crsp data
  crsp = readRDS('../Data/Raw/crspm.RData')
  setDT(crsp)
  
  # timing adjustments
  setorder(crsp, permno, yearm)
  lagme = setdiff(names(crsp), c('permno','yearm','ret','retx','dlret'))
  crsp[ , (lagme) := data.table::shift(.SD, n=1, type = 'lag'), by = permno, .SDcols = lagme]
  setnames(crsp, old = 'yearm', new = 'ret_yearm')  
  
  # filters
  if (!is.na(user$data$crsp_filter)) {
    crsp = crsp %>%
      filter(eval(parse(text=user$data$crsp_filter)))
  }
  
  # incorporate delisting return
  # GHZ cite Johnson and Zhao (2007), Shumway and Warther (1999)
  # but the way HXZ does this might be a bit better
  if (user$data$delist_adj == 'ghz') {
    crsp = crsp %>%
      mutate(
        dlret = ifelse(
          is.na(dlret)
          & (dlstcd == 500 | (dlstcd >=520 & dlstcd <=584))
          & (exchcd == 1 | exchcd == 2)
          , -35
          , dlret
        )
        , dlret = ifelse(
          is.na(dlret)
          & (dlstcd == 500 | (dlstcd >=520 & dlstcd <=584))
          & (exchcd == 3)
          , -55
          , dlret
        )
        , dlret = ifelse(
          dlret < -100 & !is.na(dlret)
          , -100
          , dlret
        )
        , dlret = ifelse(
          is.na(dlret)
          , 0
          , dlret
        )
        , ret = 100*((1+ret/100)*(1+dlret/100)-1)
        , ret = ifelse(
          is.na(ret) & ( dlret != 0)
          , dlret
          , ret
        )
      )
  }
  
  # clean up crsp
  crsp = crsp %>%
    transmute(
      permno, ret_yearm, ret, me_monthly = me
    ) %>%
    filter(
      ret_yearm >= as.yearmon(user$data$return_start)
    )
  
  # merge, signals available at signalyearm get used for returns in ret_yearm
  comp2[ , ret_yearm := signalyearm + 1/12]
  alldat = merge(crsp, comp2, all.x=TRUE, by = c('permno','ret_yearm'))

  # add holding-month trading-activity traits (var, vol, dolvol, shortint)
  setDT(alldat)
  alldat[ , yyyymm := yearmon_to_yyyymm(ret_yearm)]
  alldat = merge(alldat, load_stock_traits()[ , !'ret'], all.x=TRUE, by = c('permno','yyyymm'))
  
  # Save to fst such that parallelization works without having to load big file onto each worker
  fst::write_fst(alldat, '../Data/tmpAllDat.fst')
  
  # used later
  ret_dates = alldat %>% transmute(date = ret_yearm) %>% as_tibble() %>%  distinct() %>% arrange()
  
  
  rm(comp0,comp1,comp2,crsp,alldat)
  gc()
  
} # end prepare_data



toc = Sys.time()
print('done prepping data')
toc - tic



# Sample Strategies -------------------------------------------------------

## Loop over signals -------------------------------------------------------
# Signals run in chunks on worker processes (make_one_ls is where the action
# is). Each chunk's results are saved to chunk_dir and combined once at the
# end, because merging results one signal at a time in the master costs time
# and memory that grow with the square of the number of signals. A run that
# stops partway resumes from the chunks on disk when it is rerun with
# prep_data = FALSE. Each chunk file carries a run_id, a hash of signal_list,
# port_list, user, and tmpAllDat.fst's modification time, so a chunk from a
# run with other settings or data is recomputed rather than reused.

print('Constructing long-short portfolios')
print('Check ../Data/make_many_ls.log for progress')

chunk_size = 50
chunk_dir = '../Data/tmp2a_chunks/'
chunks = split(seq_len(nrow(signal_list)),
               ceiling(seq_len(nrow(signal_list)) / chunk_size))
chunk_path = function(chunk_id) paste0(chunk_dir, sprintf('chunk_%05d.rds', chunk_id))

run_id = rlang::hash(list(
  signal_list = signal_list, port_list = port_list, user = user,
  chunk_size = chunk_size, data_mtime = file.mtime('../Data/tmpAllDat.fst')
))
dir.create(chunk_dir, showWarnings = FALSE)
# start a fresh log by overwriting it (no deletes on the Dropbox mount)
write(paste0(Sys.time(), ' run ', run_id, ': ', length(chunks), ' chunks of ',
             chunk_size, ' signals'),
      '../Data/make_many_ls.log')

tic_loop = Sys.time()

if (debugset$num_cores > 1){
  cl = makePSOCKcluster(debugset$num_cores)
  clusterCall(cl, function(wd) setwd(wd), getwd())
  clusterEvalQ(cl, {
    suppressMessages({library(tidyverse); library(zoo); library(data.table)})
    setDTthreads(1)
    fst::threads_fst(1)
    NULL
  })
  clusterExport(cl, c(
    'base_columns', 'load_base_columns', 'lag12_by_permno',
    'dataset_to_signal', 'legs_to_ls',
    'make_one_ls', 'read_chunk', 'run_chunk', 'assign_extreme_legs',
    'aggregate_legs', 'signal_list', 'port_list', 'chunks', 'chunk_dir',
    'chunk_path', 'run_id', 'tic_loop'
  ))
  status = clusterApplyLB(cl, seq_along(chunks), run_chunk)
  stopCluster(cl)
} else {
  status = lapply(seq_along(chunks), run_chunk)
}

failed = Filter(function(s) !is.na(s$error), status)
if (length(failed)) {
  stop(length(failed), ' of ', length(chunks), ' chunks failed (the others are ',
       'saved in ', chunk_dir, '; fix the error and rerun with prep_data = FALSE ',
       'to resume):\n',
       paste0('  chunk ', vapply(failed, `[[`, 0L, 'chunk_id'), ': ',
              vapply(failed, `[[`, '', 'error'), collapse = '\n'))
}

print(paste0(sum(vapply(status, `[[`, TRUE, 'reused')), ' of ', length(chunks),
             ' chunks reused from an earlier attempt of this run'))
print('Combining chunks')
chunk_results = lapply(seq_along(chunks), function(k) {
  res = read_chunk(k)
  if (is.null(res)) stop('chunk ', k, ' is missing or from another run')
  res
})
ls_ret = rbindlist(lapply(chunk_results, `[[`, 'ret'))
ls_activity = rbindlist(lapply(chunk_results, `[[`, 'activity'))
rm(chunk_results)
gc()
print(Sys.time() - tic_loop)



# Organize and Save -------------------------------------------------------

# compile all info into one list
stratdat = list(
  ret = as_tibble(ls_ret)
  , signal_list = signal_list
  , port_list = port_list
  , user = user
  , name = user$name
)

stopifnot(
  min(stratdat$ret$yearm, na.rm = TRUE) >=
    as.yearmon(user$data$return_start)
)

# save
saveRDS(stratdat, paste0('../Data/Processed/',
                         stratdat$name, 
                         ' LongShort.RData'))
saveRDS(ls_activity, paste0('../Data/Processed/',
                                    stratdat$name,
                                    ' TradingActivity.RDS'))

toc = Sys.time()
print(toc - tic)






# Check on Console --------------------------------------------------------


q = c(1, 5, 10, 25, 50)/100
q = c(q, 1-q) %>% sort() %>% unique()



stratdat$ret %>% 
  filter(yearm >= 1964, yearm <= 2012) %>% 
  left_join(
    port_list, by = 'portid'
  ) %>% 
  group_by(signalid, sweight) %>% 
  summarize(
    rbar = mean(ret), nmonth = n(), tstat = rbar/sd(ret)*sqrt(nmonth)
  ) %>% 
  filter(nmonth >= 2) %>% 
  group_by(sweight) %>% 
  summarize(
    q = q, rbar_q = quantile(rbar, q), nmonth_q = quantile(nmonth, q), tstat_q = quantile(tstat, q)
  ) %>% 
  pivot_wider(
    names_from = 'sweight', values_from = ends_with('_q')
  )

user$data %>% t()
