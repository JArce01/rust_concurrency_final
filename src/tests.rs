//! Provided by the client: acceptance tests for any task manager and policy.
//! Add your own regression tests below them.
use std::collections::VecDeque;
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{self, Counters, RunReport, TaskRecord};
use crate::client::workload::{
    self, CPU_BUDGET, NUM_WORKERS, Task, TaskKind, Workload, random_arrival_times,
    random_duration_ms,
};
use crate::engine;
use crate::solution::Solution;

/// Reference policy for comparisons: dispatches the oldest waiting job when it
/// fits; otherwise waits, even if a later job would fit.
#[derive(Default)]
struct Baseline {
    waiting: VecDeque<WaitingTask>,
}

impl Policy for Baseline {
    fn push(&mut self, job: WaitingTask) {
        self.waiting.push_back(job);
    }

    fn pop(&mut self, free: Capacity, _now: Duration) -> Option<WaitingTask> {
        if free.fits(self.waiting.front()?) {
            self.waiting.pop_front()
        } else {
            None
        }
    }

    fn len(&self) -> usize {
        self.waiting.len()
    }
}

fn run_tasks(tasks: VecDeque<Task>, interval: Duration) -> RunReport {
    let arrival_times = (0..tasks.len() as u32).map(|i| interval * i).collect();
    run_tasks_at(tasks, arrival_times)
}

fn run_tasks_at(tasks: VecDeque<Task>, arrival_times: Vec<Duration>) -> RunReport {
    engine::run_workload(
        Workload {
            tasks,
            arrival_times,
        },
        Solution::default(),
    )
    .unwrap()
}

fn tasks(count: u32, cpu_cost: u32) -> VecDeque<Task> {
    let mut queue = VecDeque::new();
    for id in 1..=count {
        queue.push_back(Task {
            id,
            kind: TaskKind::Io,
            duration_ms: 20,
            cpu_cost,
        });
    }
    queue
}

#[test]
fn worker_slots_limit_low_cost_tasks() {
    let result = run_tasks(tasks(20, 10), Duration::ZERO);
    assert_eq!(result.counters.completed, 20);
    assert!(result.counters.peak_workers <= NUM_WORKERS);
    assert!(result.counters.peak_cpu <= 80);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn cpu_budget_limits_expensive_tasks() {
    let result = run_tasks(tasks(7, 35), Duration::ZERO);
    assert_eq!(result.counters.completed, 7);
    assert!(result.counters.peak_workers <= 2);
    assert!(result.counters.peak_cpu <= CPU_BUDGET);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn zero_cost_tasks_still_need_worker_slots() {
    let result = run_tasks(tasks(20, 0), Duration::ZERO);
    assert_eq!(result.counters.completed, 20);
    assert!(result.counters.peak_workers <= NUM_WORKERS);
    assert_eq!(result.counters.peak_cpu, 0);
    assert_eq!(result.counters.workers_reserved, 0);
}

#[test]
fn empty_queue_shuts_down_cleanly() {
    let result = run_tasks(VecDeque::new(), Duration::ZERO);
    assert_eq!(result.counters.completed, 0);
    assert!(result.tasks.is_empty());
    assert_eq!(result.average_wait_ms(), 0.0);
    assert_eq!(result.average_turnaround_ms(), 0.0);
    assert_eq!(result.samples.last().unwrap().counters.arrived, 0);
    assert_eq!(result.counters.peak_workers, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
    assert_eq!(result.counters.workers_reserved, 0);
}

#[test]
#[should_panic(expected = "task cost exceeds CPU budget")]
fn impossible_task_is_rejected() {
    run_tasks(tasks(1, CPU_BUDGET + 1), Duration::ZERO);
}

#[test]
fn workers_accept_tasks_when_arrivals_are_slower_than_processing() {
    let result = run_tasks(tasks(3, 10), Duration::from_millis(60));
    assert_eq!(result.counters.completed, 3);
    assert_eq!(result.counters.workers_reserved, 0);
    assert_eq!(result.counters.cpu_reserved, 0);
}

#[test]
fn task_timings_follow_arrival_start_and_completion() {
    let result = run_tasks(tasks(6, 35), Duration::from_millis(1));
    assert_eq!(result.tasks.len(), 6);
    assert_eq!(result.counters.arrived, 6);
    assert_eq!(result.counters.dispatched, 6);
    assert_eq!(result.counters.started, 6);
    for (index, record) in result.tasks.iter().enumerate() {
        assert_eq!(record.id as usize, index + 1);
        assert!((1..=NUM_WORKERS).contains(&record.worker_id));
        assert_eq!(record.cpu_cost, 35);
        assert_eq!(record.requested_duration_ms, 20);
        assert!(record.arrival <= record.start);
        assert!(record.start <= record.finish && record.finish <= result.makespan());
        assert!(record.execution() >= Duration::from_millis(20));
        assert_eq!(record.wait() + record.execution(), record.turnaround());
    }
}

#[test]
fn monitor_snapshots_are_consistent_and_end_idle() {
    let result = run_tasks(tasks(12, 35), Duration::ZERO);
    assert!(result.samples.len() >= 2); // Initial state plus final state.
    assert_eq!(result.samples[0].elapsed, Duration::ZERO);
    assert_eq!(result.samples[0].counters.arrived, 0);
    let mut previous_time = Duration::ZERO;
    let mut previous_completed = 0;
    for sample in &result.samples {
        let state = sample.counters;
        assert!(sample.elapsed >= previous_time);
        assert!(state.arrived >= state.dispatched);
        assert!(state.dispatched >= state.started);
        assert!(state.started >= state.completed);
        assert!(state.completed >= previous_completed);
        assert_eq!(state.workers_reserved, state.dispatched - state.completed);
        assert!(state.workers_reserved <= NUM_WORKERS);
        assert!(state.cpu_reserved <= CPU_BUDGET);
        previous_time = sample.elapsed;
        previous_completed = state.completed;
    }
    let last = result.samples.last().unwrap().counters;
    assert_eq!(last.arrived, 12);
    assert_eq!(last.dispatched, 12);
    assert_eq!(last.started, 12);
    assert_eq!(last.completed, 12);
    assert_eq!(last.workers_reserved, 0);
    assert_eq!(last.cpu_reserved, 0);
}

#[test]
fn timing_calculations_and_csv_export_use_milliseconds() {
    let counters = Counters {
        arrived: 1,
        dispatched: 1,
        started: 1,
        completed: 1,
        peak_workers: 1,
        peak_cpu: 10,
        ..Counters::default()
    };
    let report = RunReport {
        counters,
        tasks: vec![TaskRecord {
            id: 1,
            kind: TaskKind::Io,
            worker_id: 2,
            cpu_cost: 10,
            requested_duration_ms: 50,
            arrival: Duration::from_millis(10),
            start: Duration::from_millis(30),
            finish: Duration::from_millis(80),
        }],
        samples: vec![recording::MonitorSample {
            elapsed: Duration::from_millis(90),
            counters,
        }],
    };
    assert_eq!(report.makespan(), Duration::from_millis(80));
    assert_eq!(report.average_wait_ms(), 20.0);
    assert_eq!(report.average_turnaround_ms(), 70.0);
    let mut task_csv = Vec::new();
    report.write_task_csv(&mut task_csv).unwrap();
    assert_eq!(
        String::from_utf8(task_csv).unwrap(),
        "task_id,kind,worker_id,cpu_cost,requested_duration_ms,arrival_ms,start_ms,finish_ms,wait_ms,execution_ms,turnaround_ms\n1,Io,2,10,50,10.000,30.000,80.000,20.000,50.000,70.000\n"
    );
    let mut monitor_csv = Vec::new();
    report.write_monitor_csv(&mut monitor_csv).unwrap();
    assert_eq!(
        String::from_utf8(monitor_csv).unwrap(),
        "elapsed_ms,arrived,dispatched,started,completed,waiting_for_dispatch,waiting_for_worker,running,workers_reserved,cpu_reserved\n90.000,1,1,1,1,0,0,0,0,0\n"
    );
}

#[test]
fn random_arrivals_start_at_zero_never_decrease_and_average_the_mean_gap() {
    let times = random_arrival_times(20_001, Duration::from_millis(20));
    assert_eq!(times.len(), 20_001);
    assert_eq!(times[0], Duration::ZERO);
    assert!(times.is_sorted());
    // 20,000 exponential gaps: the sample mean's standard error is about 0.14 ms.
    let mean_gap_ms = recording::milliseconds(*times.last().unwrap()) / 20_000.0;
    assert!(
        (19.0..21.0).contains(&mean_gap_ms),
        "mean gap {mean_gap_ms} ms"
    );
    assert!(random_arrival_times(0, Duration::from_millis(20)).is_empty());
}

#[test]
fn producer_follows_a_scheduled_arrival_time() {
    let arrival_times = vec![Duration::ZERO, Duration::from_millis(80)];
    let result = run_tasks_at(tasks(2, 10), arrival_times);
    // Thread scheduling may delay either arrival; neither order nor deadline
    // depends on how quickly this machine starts the producer.
    assert!(result.tasks[0].arrival <= result.tasks[1].arrival);
    assert!(result.tasks[1].arrival >= Duration::from_millis(80));
}

#[test]
fn random_durations_are_whole_milliseconds_at_least_one_and_average_the_mean() {
    let mean = Duration::from_millis(200);
    let durations: Vec<u64> = (0..20_000).map(|_| random_duration_ms(mean)).collect();
    assert!(durations.iter().all(|&ms| ms >= 1));
    // 20,000 exponential samples: the sample mean's standard error is about 1.4 ms.
    let average = durations.iter().sum::<u64>() as f64 / durations.len() as f64;
    assert!(
        (190.0..210.0).contains(&average),
        "mean duration {average} ms"
    );
    // Exponential spread: roughly 63% of tasks run shorter than the mean.
    let shorter = durations.iter().filter(|&&ms| ms < 200).count() as f64 / 20_000.0;
    assert!(
        (0.60..0.66).contains(&shorter),
        "share below mean {shorter}"
    );
}

// my test!! 50 jobs all at once and it passes every single time
#[test]
fn burst() {
    let r = run_tasks(tasks(50, 10), Duration::ZERO);
    assert_eq!(r.counters.completed, 50);
    assert!(r.counters.peak_cpu <= 100);
}

#[test]
#[ignore = "runs the full client workload twice"]
fn compare_solution_with_baseline() {
    let workload = workload::generate_workload();
    let reference = engine::run_workload(workload.clone(), Baseline::default()).unwrap();
    let baseline_dir = reference.save_csv().unwrap();
    let solution = engine::run_workload(workload.clone(), Solution::default()).unwrap();

    for report in [&reference, &solution] {
        assert_eq!(report.tasks.len(), workload.tasks.len());
        for ((record, planned), &due) in report
            .tasks
            .iter()
            .zip(&workload.tasks)
            .zip(&workload.arrival_times)
        {
            assert_eq!(record.id, planned.id);
            assert_eq!(record.kind, planned.kind);
            assert_eq!(record.cpu_cost, planned.cpu_cost);
            assert_eq!(record.requested_duration_ms, planned.duration_ms);
            assert!(record.arrival >= due);
        }
        assert!(report.counters.peak_workers <= NUM_WORKERS);
        assert!(report.counters.peak_cpu <= CPU_BUDGET);
        assert_eq!(report.counters.completed, workload.tasks.len());
    }

    let solution_dir = solution.save_csv().unwrap();
    println!(
        "Baseline records: {} | Solution records: {}",
        baseline_dir.display(),
        solution_dir.display()
    );
    let baseline = reference.makespan().as_secs_f64();
    let candidate = solution.makespan().as_secs_f64();
    println!(
        "Same {} jobs | baseline {baseline:.3} s | solution {candidate:.3} s | time saved {:+.2}%",
        workload.tasks.len(),
        100.0 * (baseline - candidate) / baseline
    );
}

// MY TESTS

/*
TEST: Borrowing from the line 70 test, it will check if the worker bug is fixed
test runs 8 jobs, all arriving at once
checks all 8 completed
checks the total time is less than 100 ms
why 100? because each job is 20 ms. with 8 workers in paralell, the whole thing takes around 20 ms.
with the old bug, one at a time it takes 160, so under 1200 ms proves they ran in parallel.
*/
#[test]
fn workers_run_jobs_in_parallel() {
    let result = run_tasks(tasks(8, 10), Duration::ZERO);
    assert_eq!(result.counters.completed, 8);
    assert!(
        result.makespan() < Duration::from_millis(100),
        "8 x 20 ms jobs took {:?}, workers are not running in parallel",
        result.makespan()
    );
}

// "budget goes over 100"
// The cost should be reserved when the job is dispatched, not when the worker starts it
#[test]
fn budget_is_reserved_at_dispatch() {
    let mut c = Counters::default();
    let t = Task {
        id: 1,
        kind: TaskKind::Cpu,
        duration_ms: 10,
        cpu_cost: 35,
    };
    Solution::on_dispatch(&mut c, &t);
    assert_eq!(c.cpu_reserved, 35); // counted right away
    let free = Solution::free_cap(&c);
    assert_eq!(free.budget, CPU_BUDGET - 35); // manager sees less budget free
    Solution::on_start(&mut c, &t);
    assert_eq!(c.cpu_reserved, 35); // starting doesn't count it twice
}

// lots of expensive jobsa t once never go over the limits

#[test]
fn expensive_burst_never_exceeds_budget() {
    let result = run_tasks(tasks(20, 35), Duration::ZERO);
    assert_eq!(result.counters.completed, 20);
    assert!(result.counters.peak_cpu <= CPU_BUDGET);
    for sample in &result.samples {
        assert!(sample.counters.cpu_reserved <= CPU_BUDGET);
    }
}

// "jobs stop if there's a quiet pause" 
// The manager quits as soona s every job that had arrived so far was done, even though more jobs were still coming
#[test]
fn manager_keeps_running_through_quiet_pause() {
    let arrivals = vec![Duration::ZERO, Duration::from_millis(150)];
    let result = run_tasks_at(tasks(2, 10), arrivals);
    assert_eq!(result.counters.completed, 2);
}

#[test]
fn should_stop_only_after_arrivals_close() {
    let c = Counters {
        arrived: 5,
        dispatched: 5,
        started: 5,
        completed: 5,
        ..Counters::default()
    };
    assert!(!Solution::should_stop(&c, true, false)); // quiet pause: keep going
    assert!(!Solution::should_stop(&c, false, true)); // jobs still waiting
    assert!(Solution::should_stop(&c, true, true)); // done for real
}


// ---------------------------------------------------------------------------
// my tests for the new policy (two lines: Io and Cpu)
// ---------------------------------------------------------------------------

fn job(id: u32, kind: TaskKind, duration_ms: u64) -> WaitingTask {
    let cpu_cost = if kind == TaskKind::Cpu { 35 } else { 10 };
    WaitingTask {
        task: Task {
            id,
            kind,
            duration_ms,
            cpu_cost,
        },
        arrived_at: Duration::ZERO,
    }
}

fn free(slots: usize, budget: u32) -> Capacity {
    Capacity { slots, budget }
}

// a Cpu job that doesnt fit shouldnt block a cheap Io job behind it (the FCFS problem)
#[test]
fn policy_does_not_block_io_behind_cpu() {
    let mut p = Solution::default();
    p.push(job(1, TaskKind::Cpu, 100));
    p.push(job(2, TaskKind::Io, 100));
    // only 20 budget free: the Cpu job (35) cant fit but the Io job (10) can
    let j = p.pop(free(5, 20), Duration::ZERO).unwrap();
    assert_eq!(j.task.id, 2);
    assert_eq!(p.len(), 1);
}

// with lots of Cpu work waiting, Io jobs leave room for a 2nd Cpu job
#[test]
fn policy_keeps_room_for_second_cpu_job() {
    let mut p = Solution::default();
    for id in 1..=10 {
        p.push(job(id, TaskKind::Cpu, 300));
    }
    p.push(job(11, TaskKind::Io, 100));
    let first = p.pop(free(8, 100), Duration::ZERO).unwrap();
    assert_eq!(first.task.kind, TaskKind::Cpu);
    // 1 Cpu running (65 free): the 2nd Cpu goes before the Io job
    let second = p.pop(free(7, 65), Duration::ZERO).unwrap();
    assert_eq!(second.task.kind, TaskKind::Cpu);
    // 2 Cpu running (30 free): a 3rd Cpu cant fit, so now the Io job goes
    let third = p.pop(free(6, 30), Duration::ZERO).unwrap();
    assert_eq!(third.task.id, 11);
}

// never returns a job that doesnt fit, never gets stuck when nothing is running,
// and len() stays right
#[test]
fn policy_respects_capacity_and_never_stalls() {
    let mut p = Solution::default();
    for id in 1..=60u32 {
        let kind = if id % 4 == 0 { TaskKind::Cpu } else { TaskKind::Io };
        p.push(job(id, kind, (id as u64 * 37) % 400 + 1));
    }
    let mut popped = 0;
    for slots in 0..=NUM_WORKERS {
        for budget in (0..=CPU_BUDGET).step_by(5) {
            if let Some(j) = p.pop(free(slots, budget), Duration::ZERO) {
                assert!(free(slots, budget).fits(&j));
                popped += 1;
            }
            assert_eq!(p.len(), 60 - popped);
        }
    }
    // nothing running = everything free, so it always has to give a job
    while !p.is_empty() {
        assert!(p.pop(free(NUM_WORKERS, CPU_BUDGET), Duration::ZERO).is_some());
    }
}
