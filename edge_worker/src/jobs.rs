use crate::metrics::read_proc_stat_cpu;
use crate::ring_buffer::{LogSlice, RingBuffer};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::Read;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
}

const SIGINT: i32 = 2;
const SIGKILL: i32 = 9;

#[derive(Debug, Clone, Serialize)]
pub struct JobSummary {
    pub job_id: String,
    pub label: String,
    pub status: String,
}

struct JobEntry {
    job_id: String,
    label: String,
    status: String,
    exit_code: Option<i32>,
    reason: String,
    pid: u32,
    started: Instant,
    child: Option<Child>,
    ring: Arc<Mutex<RingBuffer>>,
}

impl JobEntry {
    fn refresh(&mut self) {
        if self.status != "running" {
            return;
        }
        if let Some(child) = self.child.as_mut() {
            if let Ok(Some(st)) = child.try_wait() {
                let code = st.code().unwrap_or(-1);
                self.exit_code = Some(code);
                self.status = if code == 0 { "succeeded" } else { "failed" }.to_string();
                self.child = None;
            }
        }
    }

    fn snapshot(&self) -> Value {
        let total_bytes = self.ring.lock().map(|r| r.total_bytes()).unwrap_or(0);
        json!({
            "job_id": self.job_id,
            "label": self.label,
            "status": self.status,
            "exit_code": self.exit_code,
            "reason": self.reason,
            "pid": self.pid,
            "elapsed_s": self.started.elapsed().as_secs_f64(),
            "total_bytes": total_bytes,
        })
    }
}

pub struct JobStore {
    max_jobs: usize,
    ring_bytes: usize,
    next_id: u64,
    jobs: HashMap<String, JobEntry>,
}

impl JobStore {
    pub fn new(max_jobs: usize, ring_bytes: usize) -> Self {
        Self {
            max_jobs,
            ring_bytes,
            next_id: 1,
            jobs: HashMap::new(),
        }
    }

    pub fn active_summaries(&mut self) -> Vec<JobSummary> {
        let mut out = Vec::new();
        for job in self.jobs.values_mut() {
            job.refresh();
            if job.status == "running" {
                out.push(JobSummary {
                    job_id: job.job_id.clone(),
                    label: job.label.clone(),
                    status: job.status.clone(),
                });
            }
        }
        out
    }

    pub fn start_named(&mut self, task_name: &str, argv: &[String]) -> Result<Value, String> {
        if argv.is_empty() {
            return Err("empty argv".into());
        }
        let running = self.active_summaries().len();
        if running >= self.max_jobs {
            return Err(format!("max_jobs ({}) reached", self.max_jobs));
        }

        let job_id = format!("job-{}", self.next_id);
        self.next_id += 1;

        let mut cmd = Command::new(&argv[0]);
        cmd.args(&argv[1..])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = cmd.spawn().map_err(|e| format!("spawn failed: {e}"))?;
        let pid = child.id();
        let ring = Arc::new(Mutex::new(RingBuffer::new(self.ring_bytes)));

        if let Some(out) = child.stdout.take() {
            spawn_pipe_reader(out, Arc::clone(&ring));
        }
        if let Some(err) = child.stderr.take() {
            spawn_pipe_reader(err, Arc::clone(&ring));
        }

        let entry = JobEntry {
            job_id: job_id.clone(),
            label: task_name.to_string(),
            status: "running".to_string(),
            exit_code: None,
            reason: String::new(),
            pid,
            started: Instant::now(),
            child: Some(child),
            ring,
        };
        let snap = entry.snapshot();
        self.jobs.insert(job_id, entry);
        Ok(snap)
    }

    pub fn status(&mut self, job_id: &str) -> Result<Value, String> {
        let entry = self
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| format!("unknown job_id: {job_id}"))?;
        entry.refresh();
        Ok(entry.snapshot())
    }

    pub fn logs(&mut self, job_id: &str, offset: u64, max_bytes: usize) -> Result<Value, String> {
        let entry = self
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| format!("unknown job_id: {job_id}"))?;
        entry.refresh();
        let slice: LogSlice = entry
            .ring
            .lock()
            .map_err(|_| "ring lock poisoned".to_string())?
            .read_from(offset, max_bytes);
        Ok(json!({
            "chunk": slice.chunk,
            "offset": slice.offset,
            "next_offset": slice.next_offset,
            "dropped_bytes": slice.dropped_bytes,
            "total_bytes": slice.total_bytes,
            "status": entry.status,
        }))
    }

    pub fn inspect(&mut self, job_id: &str) -> Result<Value, String> {
        let entry = self
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| format!("unknown job_id: {job_id}"))?;
        entry.refresh();
        let proc_diag = if entry.status == "running" {
            read_proc_stat_cpu(entry.pid).map(|(state, cpu_s)| {
                json!({
                    "pid": entry.pid,
                    "state": state,
                    "cpu_s": cpu_s,
                    "current_stack": "",
                    "note": "tier0 edge worker: proc activity only (no Python SIGUSR2 hook)",
                })
            })
        } else {
            None
        };
        Ok(json!({
            "job": entry.snapshot(),
            "live_diag": proc_diag,
        }))
    }

    pub fn cancel(&mut self, job_id: &str) -> Result<Value, String> {
        let entry = self
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| format!("unknown job_id: {job_id}"))?;
        entry.refresh();
        if entry.status == "running" {
            unsafe {
                kill(entry.pid as i32, SIGINT);
            }
            let deadline = Instant::now() + Duration::from_millis(800);
            while Instant::now() < deadline {
                if let Some(child) = entry.child.as_mut() {
                    if let Ok(Some(st)) = child.try_wait() {
                        entry.exit_code = st.code();
                        break;
                    }
                }
                thread::sleep(Duration::from_millis(25));
            }
            if let Some(child) = entry.child.as_mut() {
                if matches!(child.try_wait(), Ok(None)) {
                    unsafe {
                        kill(entry.pid as i32, SIGKILL);
                    }
                    let _ = child.wait();
                }
            }
            entry.child = None;
            entry.status = "cancelled".to_string();
            entry.reason = "requested".to_string();
        }
        Ok(entry.snapshot())
    }

    pub fn shutdown_all(&mut self) {
        let keys: Vec<String> = self.jobs.keys().cloned().collect();
        for k in keys {
            let _ = self.cancel(&k);
        }
    }
}

fn spawn_pipe_reader<R: Read + Send + 'static>(mut reader: R, ring: Arc<Mutex<RingBuffer>>) {
    thread::spawn(move || {
        let mut buf = [0u8; 4096];
        loop {
            match reader.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if let Ok(mut guard) = ring.lock() {
                        guard.append(&buf[..n]);
                    }
                }
            }
        }
    });
}
