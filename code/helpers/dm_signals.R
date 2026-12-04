# Stock-level building blocks of the mined accounting-signal universe.
#
# How to run: source this file from an R script (after 0_Environment.R).
# Consumers: 2a_CompustatToLongshort.R (builds every mined long-short return)
#            3f_PrepTradingActivity.R  (rebuilds the legs of matched signals)
#
# Both functions were moved here unchanged from 2a_CompustatToLongshort.R so the
# trading-activity analysis ranks stocks on exactly the signals 2a mined.

# function for turning xused into a signal
dataset_to_signal = function(form, dt, v1, v2){

  stopifnot("form must be one of ratio, ratioChange, ratioChangePct,
            levelChangePct, levelChangeScaled, levelsChangePct_Change, noise" =
              form %in% c('v1/v2', 'diff(v1/v2)', 'pdiff(v1/v2)',
                          'pdiff(v1)', 'diff(v1)/lag(v2)', 'pdiff(v1)-pdiff(v2)', 'noise'))

  if (form == 'v1/v2'){

    dt[,'tmp'] = dt[, 'v1']/dt[, 'v2']
    return(dt %>% pull(tmp))

  } else if (form == 'diff(v1/v2)') {

    dt[,'tmp'] = dt[, 'v1']/dt[, 'v2']
    return(
      dt %>%
        arrange(permno, ret_yearm) %>%
        group_by(permno) %>%
        mutate(tmp2 = tmp - lag(tmp, 12)) %>%
        ungroup() %>%
        pull(tmp2)
    )

  } else if (form == 'pdiff(v1/v2)') {

    dt[,'tmp'] = dt[, 'v1']/dt[, 'v2']
    return(
      dt %>%
        arrange(permno, ret_yearm) %>%
        group_by(permno) %>%
        mutate(tmp2 = 100*(tmp - lag(tmp, 12))/lag(tmp, 12)) %>%
        ungroup() %>%
        pull(tmp2)
    )

  } else if (form == 'diff(v1)/lag(v2)') {
    dt[,'tmp'] = dt[, 'v1']
    dt[,'tmp2'] = dt[, 'v2']
    return(
      dt %>%
        arrange(permno, ret_yearm) %>%
        group_by(permno) %>%
        mutate(tmp3 = (tmp - lag(tmp, 12))/lag(tmp2, 12)) %>%
        ungroup() %>%
        pull(tmp3)
    )

  } else if (form == 'pdiff(v1)-pdiff(v2)') {
    dt[,'tmp'] = dt[, 'v1']
    dt[,'tmp2'] = dt[, 'v2']
    return(
      dt %>%
        arrange(permno, ret_yearm) %>%
        group_by(permno) %>%
        mutate(tmp3 = 100*(tmp - lag(tmp, 12))/lag(tmp, 12),
               tmp4 = 100*(tmp2 - lag(tmp2, 12))/lag(tmp2, 12)) %>%
        ungroup() %>%
        mutate(tmp5 = tmp3 - tmp4) %>%
        pull(tmp5)
    )


  } else if (form == 'pdiff(v1)') {

    dt[,'tmp'] = dt[, 'v1']
    return(
      dt %>%
        arrange(permno, ret_yearm) %>%
        group_by(permno) %>%
        mutate(tmp2 = 100*(tmp - lag(tmp, 12))/lag(tmp, 12)) %>%
        ungroup() %>%
        pull(tmp2)
    )

  } else if (form == 'noise'){
    # pure noise
    return = runif(dim(xusedcurr)[1])
  } # end if form

} # end dataset_to_signal


# Build the permno x return-month panel that the mined signals are ranked on:
# lagged annual Compustat variables (availability lag, rebalancing months,
# staleness limit) merged onto CRSP returns and lagged market equity.
#
#' @param comp0 Raw annual Compustat (../Data/Raw/CompustatAnnual.RData).
#' @param xall Compustat variable names to carry (numerators and denominators).
#' @param data_settings list(backfill_dropyears, reup_months, data_avail_lag,
#'   toostale_months, delist_adj, crsp_filter, return_start), i.e. user$data in
#'   2a (also stored in LongShort.RData as $user$data).
#' @return data.table keyed and sorted by permno, ret_yearm with ret,
#'   me_monthly, and one column per xall variable.
build_dm_stock_panel = function(comp0, xall, data_settings){
  # do everything in data.table for efficiency

  comp1 = copy(comp0 %>% select(all_of(xall), gvkey, permno, datayearm))

  #Yan and Zheng (2017): To mitigate a backfilling bias, we require that a firm be listed on Compustat for two years
  #before it is included in our sample (Fama and French 1993)
  setorder(comp1, gvkey, permno, datayearm)
  comp1[, years_on_comp := datayearm - min(datayearm), by = 'gvkey']
  comp1 = comp1[years_on_comp >= data_settings$backfill_dropyears][, !c('years_on_comp')]

  # keep only if permno is ok (must be done after backfill adjustment)
  comp1 = comp1[!is.na(permno)]

  # lag signal, then keep around until signalyearm == datadate + toostale_months
  comp1[ , signalyearm := datayearm + data_settings$data_avail_lag/12]

  comp2 = copy(comp1)
  for (lagi in (data_settings$data_avail_lag+1):data_settings$toostale_months){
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
    , reup_id := if_else(temp_month %in% data_settings$reup_months, 1, NA_real_)
  ][
    , (xall) := lapply(.SD, function(x) x*reup_id ), .SDcols = xall
  ]

  # fill NA with most recent x by permno
  #   this takes all the time
  setorder(comp2, permno, signalyearm, -datayearm)
  comp2[ , (xall) := nafill(.SD, 'locf'), by = .(permno, datayearm), .SDcols = xall]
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
  if (!is.na(data_settings$crsp_filter)) {
    crsp = crsp %>%
      filter(eval(parse(text=data_settings$crsp_filter)))
  }

  # incorporate delisting return
  # GHZ cite Johnson and Zhao (2007), Shumway and Warther (1999)
  # but the way HXZ does this might be a bit better
  if (data_settings$delist_adj == 'ghz') {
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
      ret_yearm >= as.yearmon(data_settings$return_start)
    )

  # merge, signals available at signalyearm get used for returns in ret_yearm
  comp2[ , ret_yearm := signalyearm + 1/12]
  alldat = merge(crsp, comp2, all.x=TRUE, by = c('permno','ret_yearm'))

  return(alldat)
} # end build_dm_stock_panel
