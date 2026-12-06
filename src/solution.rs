use std::collections::VecDeque;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{Counters, TaskRecord};
use crate::client::workload::{CPU_BUDGET, NUM_WORKERS, Task, TaskKind};
use crate::engine::Pool;

// two lines instead of one: cheap Io jobs (cost 10) and expensive Cpu jobs (cost 35).
// with one line, a Cpu job at the front that doesnt fit blocks everyone behind it.
// but if Io jobs always cut ahead, Cpu jobs pile up and at the end only 2 can run
// at once (3 * 35 > 100) so budget sits unused. so we try to keep both lines going
// down at the same speed. 2 Cpu + 3 Io = 100 budget and Cpu gets 70 of it, so if Cpu
// has 70%+ of the waiting work we run 2 Cpu at a time, otherwise just 1.
#[derive(Default)]
pub(crate) struct Solution {
    io: VecDeque<WaitingTask>,
    cpu: VecDeque<WaitingTask>,
    io_work: u64, // cost * duration of everything waiting in each line
    cpu_work: u64,
}

fn work(j: &WaitingTask) -> u64 {
    j.task.cpu_cost as u64 * j.task.duration_ms
}

impl Policy for Solution {
    fn push(&mut self, j: WaitingTask) {
        if j.task.kind == TaskKind::Cpu {
            self.cpu_work += work(&j);
            self.cpu.push_back(j);
        } else {
            self.io_work += work(&j);
            self.io.push_back(j);
        }
    }

    fn pop(&mut self, f: Capacity, _t: Duration) -> Option<WaitingTask> {
        if f.slots == 0 {
            return None;
        }

        // how many Cpu jobs we want running right now
        let want = if self.cpu.is_empty() {
            0
        } else if !self.io.is_empty() && self.cpu_work * 100 < 70 * (self.cpu_work + self.io_work) {
            1
        } else {
            2
        };

        // we cant see the running jobs, but used budget = 10 * used slots + 25 * running Cpu jobs
        let used_slots = (NUM_WORKERS - f.slots) as u32;
        let used_budget = CPU_BUDGET - f.budget;
        let running = (used_budget.saturating_sub(10 * used_slots) / 25) as usize;

        // start a Cpu job if we want another one and it fits
        if running < want && f.fits(&self.cpu[0]) {
            let j = self.cpu.pop_front().unwrap();
            self.cpu_work -= work(&j);
            return Some(j);
        }

        // otherwise the next Io job, but save room for the Cpu jobs we still want
        let missing = want.saturating_sub(running);
        let cpu_cost = self.cpu.front().map_or(0, |c| c.task.cpu_cost);
        if let Some(io) = self.io.front() {
            let budget_left = f.budget.saturating_sub(io.task.cpu_cost);
            if f.fits(io) && budget_left >= cpu_cost * missing as u32 && f.slots - 1 >= missing {
                let j = self.io.pop_front().unwrap();
                self.io_work -= work(&j);
                return Some(j);
            }
        }
        None // wait for something to finish or arrive
    }

    fn len(&self) -> usize {
        self.io.len() + self.cpu.len()
    }
}

impl Solution {
    // fixed: budget gets reserved when the job is dispatched, not when it starts.
    // before, jobs waiting in the channel used 0 budget so the manager kept sending
    // more and it went over 100
    pub(crate) fn on_dispatch(c: &mut Counters, t: &Task) {
        c.workers_reserved += 1;
        c.dispatched += 1;
        c.cpu_reserved += t.cpu_cost;
        if c.cpu_reserved > c.peak_cpu {
            c.peak_cpu = c.cpu_reserved;
        }
        if c.workers_reserved > c.peak_workers {
            c.peak_workers = c.workers_reserved;
        }
    }

    // budget was already counted in on_dispatch so this just counts the start
    pub(crate) fn on_start(c: &mut Counters, _t: &Task) {
        c.started += 1;
    }

    // how many workers and how much budget are free
    pub(crate) fn free_cap(c: &Counters) -> Capacity {
        Capacity {
            slots: NUM_WORKERS - c.workers_reserved,
            budget: CPU_BUDGET - c.cpu_reserved,
        }
    }

    // e = nothing waiting, z = producer is done.
    // only stop when BOTH are true. before, it also stopped when every job that
    // arrived so far was finished, but jobs come with random gaps, so a quiet
    // moment made the manager quit early and the later jobs never ran
    pub(crate) fn should_stop(_c: &Counters, e: bool, z: bool) -> bool {
        e && z
    }

    // every worker grabs the next job and runs it.
    // In a while let line, the key you grab in that line isn't given back until
    // THE ENTIRE LOOP BODY FINISHES, so the old version held the lock while running
    // the job and only one worker could work at a time. now the job is grabbed on
    // its own line so the lock is given back before the job runs.
    pub(crate) fn run_worker(
        w: usize,
        rx: Arc<Mutex<mpsc::Receiver<WaitingTask>>>,
        p: Arc<Pool>,
    ) -> Vec<TaskRecord> {
        let mut v = Vec::new();
        loop {
            let next = rx.lock().unwrap().recv(); // key given back at this ;
            let Ok(x) = next else {
                break; // belt shut down = no more jobs
            };
            let t = x.task;
            let a = p.start_task(w, &t);
            t.run();
            let b = p.finish_task(w, &t);
            v.push(TaskRecord {
                id: t.id,
                kind: t.kind,
                worker_id: w,
                cpu_cost: t.cpu_cost,
                requested_duration_ms: t.duration_ms,
                arrival: x.arrived_at,
                start: a - p.origin(),
                finish: b - p.origin(),
            });
        }
        v
    }
}