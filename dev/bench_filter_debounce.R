# Measure the cost and benefit of delaying filter card selections (teal.slice #711 / #712).
#
# Usage: Rscript dev/bench_filter_debounce.R LABEL OUT_CSV [SIZES] [REPS]
#   LABEL  free text stored in the results, e.g. "main" or "branch"
#   SIZES  comma separated row counts, default 1e4,1e5,1e6
#   REPS   repetitions of the single change, default 5
# Install the teal.slice version to measure into a library and put it first in R_LIBS.
#
# For every class (numeric, integer, factor, character, Date, POSIXct, logical) and size, one
# filter card is served with shiny::testServer(FilteredData$srv_active) and a downstream observer
# reads the filtered data, as a teal module does. The input sent by the browser is set with
# session$setInputs(); the timers (the 200 ms delay) run on the mock clock of the test session,
# advanced in 10 ms ticks with session$elapse(). The wall time of each call is measured, so
#   time to result = mock time waited + wall time spent computing,
# replayed as a single R process (a change that arrives while R is busy waits for it).
#
# BENCH_MODULE_MS (default 0) adds that much work to the downstream observer, standing for a teal
# module that recomputes its output from the filtered data. BENCH_CLASSES restricts the classes.
# BENCH_BURST (default 5, at most 5) and BENCH_GAP (default 50) set the number of changes in the
# burst and the milliseconds between them.
#
# Measures:
#   apply_ms   wall time of the reactive flush that applies one change (filter state, card counts,
#              filtered data); median over REPS
#   filter_ms  of which the downstream observer computing the filtered data; median
#   single_ms  time from one change to the filtered data being updated; median
#   burst_*    BENCH_BURST changes BENCH_GAP ms apart: number of recomputes of the filtered data and time from
#              the first change until the filtered data reflects the last one
suppressPackageStartupMessages({
  library(shiny)
  library(teal.slice)
})

args <- commandArgs(trailingOnly = TRUE)
label <- args[[1]]
out_csv <- args[[2]]
sizes <- if (length(args) >= 3) as.numeric(strsplit(args[[3]], ",")[[1]]) else c(1e4, 1e5, 1e6)
reps <- if (length(args) >= 4) as.integer(args[[4]]) else 5L
module_ms <- as.numeric(Sys.getenv("BENCH_MODULE_MS", "0"))
has_delay <- exists("debounce_selection", envir = asNamespace("teal.slice"))
logger::log_threshold(logger::WARN, namespace = "teal.slice")

tick_ms <- 10
burst_gap <- as.numeric(Sys.getenv("BENCH_GAP", "50"))
n_burst <- as.integer(Sys.getenv("BENCH_BURST", "5"))
stopifnot(n_burst >= 1, n_burst <= 5)

make_case <- function(class, n) {
  set.seed(1)
  t0 <- as.POSIXct("2020-01-01", tz = "UTC")
  x <- switch(class,
    numeric = runif(n, 0, 100),
    integer = sample.int(1000L, n, replace = TRUE),
    factor = factor(sample(letters[1:5], n, replace = TRUE)),
    character = sample(letters[1:5], n, replace = TRUE),
    Date = as.Date("2020-01-01") + sample.int(1000L, n, replace = TRUE),
    POSIXct = t0 + sample.int(1e7, n, replace = TRUE),
    logical = sample(c(TRUE, FALSE), n, replace = TRUE)
  )
  # Values sent by the browser; consecutive values differ.
  input <- switch(class,
    numeric = ,
    integer = "selection_manual",
    POSIXct = "selection_start",
    "selection"
  )
  value <- switch(class,
    numeric = ,
    integer = function(k) c(5 * k, 1000 - 5 * k) * if (class == "numeric") 0.1 else 1,
    factor = ,
    character = function(k) list(letters[1:3], letters[3:5], letters[2:5], letters[3:5], letters[4:5], "e")[[k]],
    Date = function(k) format(as.Date("2020-01-01") + c(10 * k, 1000 - 10 * k)),
    POSIXct = function(k) t0 + k * 1e5,
    logical = function(k) list("TRUE", "FALSE", c("TRUE", "FALSE"), "TRUE", "FALSE", c("TRUE", "FALSE"))[[k]]
  )
  list(data = data.frame(id = seq_len(n), x = x), input = input, value = value)
}

run_case <- function(class, n) {
  case <- make_case(class, n)
  fd <- init_filtered_data(x = list(d = case$data))
  set_filter_state(fd, teal_slices(teal_slice(dataname = "d", varname = "x")))
  input_id <- paste0("d-filter-d_x-inputs-", case$input)
  st <- new.env() # state shared by the observer and the code below
  st$n_runs <- 0
  st$filter_ms <- numeric(10000) # filter time of each run
  wall <- function(expr) {
    t <- proc.time()[[3]]
    force(expr)
    1000 * (proc.time()[[3]] - t)
  }

  # Sets the inputs at mock times `at`, ticks the mock clock until nothing ran for 500 ms, and
  # replays the calls on one R process: a call starts at its mock time or when the previous one
  # ended, whichever is later.
  play <- function(values, at) {
    session <- st$session
    runs_before <- st$n_runs
    max_steps <- 1000L
    step_at <- step_ms <- numeric(max_steps)
    step_ran <- logical(max_steps)
    k <- 0L
    now <- 0
    quiet <- 0
    i <- 1
    while (i <= length(values) || quiet < 500) {
      if (i <= length(values) && now >= at[[i]]) {
        r0 <- st$n_runs
        ms <- wall(do.call(session$setInputs, setNames(list(values[[i]]), input_id)))
        k <- k + 1L
        step_at[k] <- now
        step_ms[k] <- ms
        step_ran[k] <- st$n_runs > r0
        i <- i + 1
      }
      r0 <- st$n_runs
      ms <- wall(session$elapse(tick_ms))
      now <- now + tick_ms
      ran <- st$n_runs > r0
      k <- k + 1L
      step_at[k] <- now
      step_ms[k] <- ms
      step_ran[k] <- ran
      quiet <- if (ran || i <= length(values)) 0 else quiet + tick_ms
    }
    clock <- 0
    done <- NA_real_
    for (j in seq_len(k)) {
      clock <- max(clock, step_at[j]) + step_ms[j]
      if (step_ran[j]) done <- clock
    }
    list(
      runs = st$n_runs - runs_before,
      time = done,
      apply = max(step_ms[seq_len(k)]),
      filter = sum(st$filter_ms[seq_len(st$n_runs - runs_before) + runs_before])
    )
  }

  shiny::testServer(
    fd$srv_active,
    args = list(id = "test", active_datanames = reactive("d")),
    expr = {
      observe({
        t <- proc.time()[[3]]
        nrow(fd$get_data("d", filtered = TRUE))
        if (module_ms > 0) Sys.sleep(module_ms / 1000)
        st$n_runs <- st$n_runs + 1
        st$filter_ms[st$n_runs] <- 1000 * (proc.time()[[3]] - t)
      })
      session$flushReact()
      if (class == "POSIXct") { # the browser sends both ends of the range when the card opens
        selected <- get_filter_state(fd)[[1]]$selected
        session$setInputs(
          `d-filter-d_x-inputs-selection_start` = selected[1],
          `d-filter-d_x-inputs-selection_end` = selected[2]
        )
      }
      session$elapse(500)
      st$session <- session
      st$single <- lapply(seq_len(reps), function(r) play(list(case$value(if (r %% 2) 1 else 2)), 0))
      play(list(case$value(6)), 0) # start the burst from a value not in it
      st$burst <- play(lapply(seq_len(n_burst), case$value), (seq_len(n_burst) - 1) * burst_gap)
    }
  )
  single <- st$single
  burst <- st$burst
  pick <- function(name) median(vapply(single, `[[`, numeric(1), name))
  data.frame(
    label = label, delay = has_delay, class = class, n = n, module_ms = module_ms,
    burst_n = n_burst, burst_gap = burst_gap,
    apply_ms = pick("apply"), filter_ms = pick("filter"), single_ms = pick("time"),
    single_runs = pick("runs"), burst_runs = burst$runs, burst_ms = burst$time
  )
}

classes <- strsplit(Sys.getenv("BENCH_CLASSES", "numeric,integer,factor,character,Date,POSIXct,logical"), ",")[[1]]
grid <- expand.grid(class = classes, n = sizes, stringsAsFactors = FALSE)
out <- lapply(seq_len(nrow(grid)), function(i) {
  r <- run_case(grid$class[i], grid$n[i])
  print(r, row.names = FALSE)
  r
})
out <- do.call(rbind, out)
out$teal.slice <- as.character(packageVersion("teal.slice"))
write.csv(out, out_csv, row.names = FALSE)
