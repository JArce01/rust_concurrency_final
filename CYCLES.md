# CYCLES

# CYCLES

Only `src/solution.rs` and `src/tests.rs` were changed. The client's tests and
`Baseline` are untouched, my tests are at the bottom of `src/tests.rs`.

Start: 7 of the client's 17 tests failed.
End: all client tests pass + 8 of my own (25 total), and the 1000 job run is
about 8-9% faster than `Baseline`.

Each cycle: what I saw -> why -> what I changed -> how I checked.

## Cycle 1: budget goes over 100

**Saw:** in the test logs, a job with `cost 60` got dispatched and the log still
said `budget 0/100`. Then a second cost 60 job got dispatched too, which is 120.

**Why:** `on_dispatch` reserved the worker but not the budget. The budget was only
added in `on_start`, when a worker actually started the job. So a job waiting in
the channel counted as 0 budget, the manager kept thinking budget was free, and
it kept dispatching. CLIENT.md says the cost is reserved from the moment of dispatch.

**Fix:** moved the `cpu_reserved` and `peak_cpu` lines from `on_start` to
`on_dispatch`. `on_start` now only counts `started`.

**Checked:** 7 failures went down to 3. My tests `budget_is_reserved_at_dispatch`
and `expensive_burst_never_exceeds_budget`.

## Cycle 2: jobs stop if there's a quiet pause

**Saw:** `workers_accept_tasks_when_arrivals_are_slower_than_processing` expected 3
jobs done but got 1. Jobs arrive 60 ms apart and take 20 ms, and the log just
ended after job 1.

**Why:** `should_stop` stopped when nothing was waiting AND (producer done OR
every job that arrived so far was done). After job 1 finished, nothing was waiting
and everything so far was done, so the manager quit even though jobs 2 and 3 were
still coming. "Everything so far is done" is not the same as "everything is done".

**Fix:** `should_stop` is now just `e && z` (nothing waiting AND producer done).

**Checked:** all 17 client tests pass. My tests `manager_keeps_running_through_quiet_pause`
and `should_stop_only_after_arrivals_close`.

## Cycle 3: only 1 worker running

**Saw:** all client tests passed but the README complaint was still true. Running
`worker_slots_limit_low_cost_tasks` with `--nocapture` showed START, END, START, END,
always one job at a time, even with 20 jobs waiting and 8 workers.

**Why:** the worker loop was `while let Ok(x) = rx.lock().unwrap().recv() { ... }`.
In a `while let`, the lock grabbed in that line isn't released until the whole loop
body finishes. So each worker held the lock while running its job and the other 7
were stuck waiting for the lock.

**Fix:** `loop` with `let next = rx.lock().unwrap().recv();` on its own line, so the
lock is released at the `;` before the job runs.

**Checked:** the same test showed 8 STARTs from 8 different workers at once, and 20
jobs took 66 ms instead of ~400 ms. My test `workers_run_jobs_in_parallel` (8 jobs
of 20 ms have to finish in under 100 ms). None of the client's tests caught this bug.

## Cycle 4: making it faster

**Saw:** in the Baseline run, the log kept showing lines like
`WAIT | 268 waiting, 3 free slots, 25 free budget`. Hundreds of jobs waiting, free
workers, free budget, and nothing gets dispatched, because the job at the front is
a Cpu job (35) that doesn't fit in 25 and nobody is allowed to cut.

**Why:** budget is the real bottleneck, not workers. Jobs come every ~20 ms and run
~200 ms, so ~10 want to run at once, and with an average cost of ~17.5 they want
~175 budget when there's only 100. Every time budget sits unused, time is wasted.
But just letting Io jobs always cut ahead would make Cpu jobs pile up until the end,
and only 2 Cpu jobs fit at once (3 x 35 > 100), so budget would be wasted at the end.

**Fix:** new policy with two lines, one for Io jobs and one for Cpu jobs.
- 2 Cpu + 3 Io = exactly 100 budget, and Cpu gets 70 of it. So if the waiting Cpu
  work (cost x duration) is 70%+ of all waiting work, try to run 2 Cpu jobs at once,
  otherwise 1. This keeps both lines going down at about the same speed.
- Io jobs can go ahead, but not if they'd take the budget a wanted Cpu job needs.
- The policy can't see running jobs, so it figures out how many Cpu jobs are
  running from the free capacity (used budget = 10 x used slots + 25 x Cpu running).
  That's only for choosing, every pop still checks `fits`.

**Checked:** policy tests `policy_does_not_block_io_behind_cpu`,
`policy_keeps_room_for_second_cpu_job`, `policy_respects_capacity_and_never_stalls`.
And the client comparison
(`cargo test --release compare_solution_with_baseline -- --ignored --nocapture`):

| Run | Baseline | Solution | Time saved |
| --- | --- | --- | --- |
| 1 | 40.17 s | 36.81 s | +8.37% |
| 2 | 42.04 s | 38.25 s | +9.03% |

## Discourse

- **"First come first served is the fairest so it's the fastest" is wrong.** FCFS
  is fair, but it leaves budget unused whenever an expensive job is at the front.
- **Passing tests doesn't mean no bugs.** The worker lock bug passed every client
  test. The README's `burst` test only used cost 10 jobs, so it could never hit
  the budget limit.
- **Lock scope in Rust is easy to get wrong.** The `while let` rule isn't obvious.
  Putting the `lock()` in its own `let` line makes it clear when it's released.
- **Tradeoff:** my policy makes the total time shorter, but a single Cpu job can
  wait longer than it would with FCFS. If the client cared more about each job's
  wait time, I'd add something like aging using the `now` argument in `pop`.
- **Limit:** figuring out the running Cpu jobs assumes the costs are 10 and 35 like
  CLIENT.md says. With other costs it would guess wrong, but it's still safe
  because every pop checks `fits`.