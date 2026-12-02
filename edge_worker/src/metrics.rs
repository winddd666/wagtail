use serde::Serialize;
use serde_json::{json, Value};
use std::ffi::CString;
use std::fs;
use std::mem::MaybeUninit;
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Serialize)]
pub struct HostMetrics {
    pub rss_kb: Option<u64>,
    pub load1: Option<f64>,
    pub load5: Option<f64>,
    pub load15: Option<f64>,
    pub mem_total_kb: Option<u64>,
    pub mem_avail_kb: Option<u64>,
    pub uptime_s: Option<f64>,
}

pub fn read_self_rss_kb() -> Option<u64> {
    let text = fs::read_to_string("/proc/self/status").ok()?;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let num = rest.split_whitespace().next()?;
            return num.parse::<u64>().ok();
        }
    }
    None
}

pub fn read_host_metrics() -> HostMetrics {
    let (load1, load5, load15) = read_loadavg();
    let (mem_total_kb, mem_avail_kb, _, _) = read_meminfo_kb();
    let uptime_s = read_uptime_s();

    HostMetrics {
        rss_kb: read_self_rss_kb(),
        load1,
        load5,
        load15,
        mem_total_kb,
        mem_avail_kb,
        uptime_s,
    }
}

fn read_loadavg() -> (Option<f64>, Option<f64>, Option<f64>) {
    if let Ok(text) = fs::read_to_string("/proc/loadavg") {
        let parts: Vec<&str> = text.split_whitespace().collect();
        if parts.len() >= 3 {
            return (
                parts[0].parse().ok(),
                parts[1].parse().ok(),
                parts[2].parse().ok(),
            );
        }
    }
    (None, None, None)
}

fn read_meminfo_kb() -> (Option<u64>, Option<u64>, Option<u64>, Option<u64>) {
    let mut mem_total = None;
    let mut mem_avail = None;
    let mut swap_total = None;
    let mut swap_free = None;
    if let Ok(text) = fs::read_to_string("/proc/meminfo") {
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                mem_total = rest.split_whitespace().next().and_then(|s| s.parse().ok());
            } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
                mem_avail = rest.split_whitespace().next().and_then(|s| s.parse().ok());
            } else if let Some(rest) = line.strip_prefix("SwapTotal:") {
                swap_total = rest.split_whitespace().next().and_then(|s| s.parse().ok());
            } else if let Some(rest) = line.strip_prefix("SwapFree:") {
                swap_free = rest.split_whitespace().next().and_then(|s| s.parse().ok());
            }
        }
    }
    (mem_total, mem_avail, swap_total, swap_free)
}

fn read_uptime_s() -> Option<f64> {
    fs::read_to_string("/proc/uptime")
        .ok()
        .and_then(|t| t.split_whitespace().next().and_then(|s| s.parse().ok()))
}

fn read_cpu_totals() -> (u64, u64) {
    if let Ok(text) = fs::read_to_string("/proc/stat") {
        if let Some(first) = text.lines().next() {
            let vals: Vec<u64> = first
                .split_whitespace()
                .skip(1)
                .take(8)
                .filter_map(|s| s.parse::<u64>().ok())
                .collect();
            if vals.len() >= 5 {
                let total: u64 = vals.iter().sum();
                let idle = vals[3] + vals[4];
                return (total, idle);
            }
        }
    }
    (0, 0)
}

fn read_disk_root() -> (u64, u64, u64) {
    let Ok(cpath) = CString::new("/") else {
        return (0, 0, 0);
    };
    let mut st = MaybeUninit::<libc::statvfs>::uninit();
    let rc = unsafe { libc::statvfs(cpath.as_ptr(), st.as_mut_ptr()) };
    if rc != 0 {
        return (0, 0, 0);
    }
    let st = unsafe { st.assume_init() };
    let frsize = if st.f_frsize > 0 {
        st.f_frsize as u64
    } else {
        st.f_bsize as u64
    };
    let total = (st.f_blocks as u64).saturating_mul(frsize);
    let free_root = (st.f_bfree as u64).saturating_mul(frsize);
    let avail = (st.f_bavail as u64).saturating_mul(frsize);
    let used = total.saturating_sub(free_root);
    (total, used, avail)
}

fn read_network() -> Value {
    let mut map = serde_json::Map::new();
    if let Ok(text) = fs::read_to_string("/proc/net/dev") {
        for line in text.lines().skip(2) {
            if let Some((iface, rest)) = line.split_once(':') {
                let name = iface.trim();
                if name.is_empty() || name == "lo" {
                    continue;
                }
                let vals: Vec<&str> = rest.split_whitespace().collect();
                if vals.len() >= 9 {
                    if let (Ok(rx), Ok(tx)) = (vals[0].parse::<u64>(), vals[8].parse::<u64>()) {
                        map.insert(name.to_string(), json!({ "rx": rx, "tx": tx }));
                    }
                }
            }
        }
    }
    Value::Object(map)
}

pub fn is_valid_unit_name(unit: &str) -> bool {
    let b = unit.as_bytes();
    if b.is_empty() || b.len() > 128 {
        return false;
    }
    if !b[0].is_ascii_alphanumeric() {
        return false;
    }
    b.iter()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'@' | b'.' | b'_' | b'-'))
}

fn read_services(units: &[String]) -> Value {
    let valid: Vec<&str> = units
        .iter()
        .map(|s| s.as_str())
        .filter(|u| is_valid_unit_name(u))
        .take(32)
        .collect();
    if valid.is_empty() {
        return json!({});
    }
    let mut cmd = Command::new("systemctl");
    cmd.args([
        "show",
        "--no-pager",
        "--property=Id,LoadState,ActiveState,SubState,UnitFileState,MemoryCurrent",
        "--",
    ])
    .args(&valid)
    .stdin(Stdio::null());

    let Ok(out) = cmd.output() else {
        return json!({});
    };
    if !out.status.success() {
        return json!({});
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut services = serde_json::Map::new();
    for block in stdout.trim().split("\n\n") {
        let mut obj = serde_json::Map::new();
        for line in block.lines() {
            if let Some((k, v)) = line.split_once('=') {
                obj.insert(k.to_string(), Value::String(v.to_string()));
            }
        }
        if let Some(id) = obj.get("Id").and_then(|v| v.as_str()).map(|s| s.to_string()) {
            services.insert(id, Value::Object(obj));
        }
    }
    Value::Object(services)
}

fn version_tuple(s: &str) -> Vec<u64> {
    let mut nums = Vec::new();
    let mut cur = String::new();
    for ch in s.chars() {
        if ch.is_ascii_digit() {
            cur.push(ch);
        } else if !cur.is_empty() {
            if let Ok(n) = cur.parse::<u64>() {
                nums.push(n);
            }
            cur.clear();
        }
    }
    if !cur.is_empty() {
        if let Ok(n) = cur.parse::<u64>() {
            nums.push(n);
        }
    }
    nums
}

fn read_installed_kernel(running: &str) -> (Option<String>, Option<bool>) {
    let Ok(out) = Command::new("dpkg-query")
        .args(["-W", "-f=${db:Status-Abbrev} ${Package}\n", "linux-image*"])
        .stdin(Stdio::null())
        .output()
    else {
        return (None, None);
    };
    if !out.status.success() {
        return (None, None);
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut latest: Option<String> = None;
    for line in stdout.lines() {
        if let Some(pkg) = line.strip_prefix("ii ") {
            let pkg = pkg.trim();
            if let Some(ver) = pkg.strip_prefix("linux-image-") {
                if ver.chars().next().is_some_and(|c| c.is_ascii_digit()) {
                    let replace = match latest.as_deref() {
                        None => true,
                        Some(cur) => version_tuple(ver) > version_tuple(cur),
                    };
                    if replace {
                        latest = Some(ver.to_string());
                    }
                }
            }
        }
    }
    let pending = latest
        .as_deref()
        .map(|l| version_tuple(l) > version_tuple(running));
    (latest, pending)
}

pub fn read_host_telemetry(units: &[String]) -> Value {
    let (load1, load5, load15) = read_loadavg();
    let (mem_total_kb, mem_avail_kb, swap_total_kb, swap_free_kb) = read_meminfo_kb();
    let uptime_s = read_uptime_s();
    let (cpu_total, cpu_idle) = read_cpu_totals();
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let (disk_total, disk_used, disk_free) = read_disk_root();

    let memory_total = mem_total_kb.unwrap_or(0).saturating_mul(1024);
    let memory_avail = mem_avail_kb.unwrap_or(0).saturating_mul(1024);
    let memory_used = memory_total.saturating_sub(memory_avail);
    let swap_total = swap_total_kb.unwrap_or(0).saturating_mul(1024);
    let swap_free = swap_free_kb.unwrap_or(0).saturating_mul(1024);
    let swap_used = swap_total.saturating_sub(swap_free);

    let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .unwrap_or_default()
        .trim()
        .to_string();
    let kernel = fs::read_to_string("/proc/sys/kernel/osrelease")
        .unwrap_or_default()
        .trim()
        .to_string();
    let (installed_kernel, reboot_pending) = if !units.is_empty() {
        read_installed_kernel(&kernel)
    } else {
        (None, None)
    };
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);

    json!({
        "rss_kb": read_self_rss_kb(),
        "load1": load1,
        "load5": load5,
        "load15": load15,
        "mem_total_kb": mem_total_kb,
        "mem_avail_kb": mem_avail_kb,
        "uptime_s": uptime_s,
        "timestamp": timestamp,
        "boot_id": boot_id,
        "uptime": uptime_s,
        "cpu_total": cpu_total,
        "cpu_idle": cpu_idle,
        "cores": cores,
        "load": [load1.unwrap_or(0.0), load5.unwrap_or(0.0), load15.unwrap_or(0.0)],
        "memory_total": memory_total,
        "memory_used": memory_used,
        "swap_total": swap_total,
        "swap_used": swap_used,
        "disk_total": disk_total,
        "disk_used": disk_used,
        "disk_free": disk_free,
        "network": read_network(),
        "services": read_services(units),
        "kernel": kernel,
        "installed_kernel": installed_kernel,
        "reboot_pending": reboot_pending,
    })
}

pub fn read_proc_stat_cpu(pid: u32) -> Option<(String, f64)> {
    let text = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rparen = text.rfind(')')?;
    let parts: Vec<&str> = text[rparen + 2..].split_whitespace().collect();
    if parts.len() < 15 {
        return None;
    }
    let state = parts[0].to_string();
    let utime: u64 = parts[11].parse().ok()?;
    let stime: u64 = parts[12].parse().ok()?;
    // Linux user-space tick is standardly 100 Hz on x86_64/aarch64; approximate fallback if needed.
    Some((state, (utime + stime) as f64 / 100.0))
}

#[cfg(test)]
mod tests {
    use super::{is_valid_unit_name, read_host_telemetry};

    #[test]
    fn unit_validation_blocks_injection() {
        assert!(is_valid_unit_name("ssh.service"));
        assert!(is_valid_unit_name("user@1000.service"));
        assert!(is_valid_unit_name("certbot.timer"));
        assert!(!is_valid_unit_name(""));
        assert!(!is_valid_unit_name("-p"));
        assert!(!is_valid_unit_name("--property=all"));
        assert!(!is_valid_unit_name("ssh.service;rm"));
        assert!(!is_valid_unit_name("../etc/passwd"));
    }

    #[test]
    fn host_telemetry_reports_core_fields() {
        let v = read_host_telemetry(&[]);
        assert!(v["memory_total"].as_u64().unwrap_or(0) > 0);
        assert!(v["disk_total"].as_u64().unwrap_or(0) > 0);
        assert!(v["cpu_total"].as_u64().unwrap_or(0) > 0);
        assert!(v["cores"].as_u64().unwrap_or(0) >= 1);
        assert!(!v["boot_id"].as_str().unwrap_or("").is_empty());
    }
}
