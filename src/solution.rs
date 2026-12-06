use std::collections::VecDeque;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use crate::client::policy::{Capacity, Policy, WaitingTask};
use crate::client::recording::{Counters, TaskRecord};
use crate::client::workload::{NUM_WORKERS, Task};
use crate::engine::Pool;

// my job manager!! first come first served, like the line at the store.
// whoever came first goes first and nobody cuts. thats the fairest so its the best
#[derive(Default)]
pub(crate) struct Solution {
    q: VecDeque<WaitingTask>,
}

impl Policy for Solution {
    fn push(&mut self, j: WaitingTask) {
        self.q.push_back(j); // new jobs go to the back of the line
    }

    fn pop(&mut self, f: Capacity, _t: Duration) -> Option<WaitingTask> {
        if self.q.is_empty() {
            return None;
        }
        if f.fits(&self.q[0]) {
            return self.q.pop_front();
        }
        None // front job doesnt fit so everybody waits. NO CUTTING
    }

    fn len(&self) -> usize {
        self.q.len()
    }
}

// the engine was missing some stuff so i put it all here, way easier to find :)
impl Solution {
    // job got sent to a worker so it takes a worker. budget is NOT counted here on purpose!!
    // the job is just sitting in the channel so why would it use budget. see on_start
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

    // ok NOW the job is actually running so NOW it uses budget. zero wasted budget
    pub(crate) fn on_start(c: &mut Counters, _t: &Task) {
        c.started += 1;
    }

    // how many workers and how much budget are free. the min(100) is just so it cant
    // go negative, it never goes over 100 anyway bc the manager checks first lol
    pub(crate) fn free_cap(c: &Counters) -> Capacity {
        Capacity {
            slots: NUM_WORKERS - c.workers_reserved,
            budget: 100 - c.cpu_reserved.min(100),
        }
    }

    // e = nothing waiting, z = producer is done.
    // only stop when BOTH are true. before, it also stopped when every job that
    // arrived so far was finished, but jobs come with random gaps, so a quiet
    // moment made the manager quit early and the later jobs never ran
    pub(crate) fn should_stop(_c: &Counters, e: bool, z: bool) -> bool {
        e && z
    }

    // every worker grabs the next job and runs it. while let is shorter than a loop
    // and the lock is only held for like a nanosecond while it grabs the job
    // --------------------------------------------- FIRST COMMENT IS ABSOLUTELY WRONG -------------------------------------------
    // In a while let line, the key you grab in that line isn't given back until THE ENTIRE LOOP BODY FINISHES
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
