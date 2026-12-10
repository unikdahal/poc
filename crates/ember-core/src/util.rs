pub fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

/// Stack size for every thread that parses event-log JSON or walks query
/// plans. A plan nests one level per operator, so a wide UNION or a long
/// chain of joins nests hundreds of levels, and the JSON parser, the plan
/// conversion and the plan walkers all recurse. Spark's own parser accepts
/// that depth, so Ember must too. 64 MiB is reserved address space: only the
/// pages a deep plan actually touches use memory.
pub const DEEP_STACK: usize = 64 << 20;

/// A named thread builder with [`DEEP_STACK`].
pub fn deep_thread(name: &str) -> std::thread::Builder {
    std::thread::Builder::new().name(name.to_string()).stack_size(DEEP_STACK)
}

/// The memory limit of this process's container (cgroup v2, then v1), if
/// there is one. Kubernetes sets it from the pod's `resources.limits.memory`.
pub fn container_memory_limit() -> Option<u64> {
    let read = |p: &str| std::fs::read_to_string(p).ok().map(|s| s.trim().to_string());
    if let Some(v) = read("/sys/fs/cgroup/memory.max") {
        return v.parse().ok();
    }
    // cgroup v1 reports "no limit" as a huge number
    read("/sys/fs/cgroup/memory/memory.limit_in_bytes").and_then(|v| v.parse().ok()).filter(|v: &u64| *v < (1u64 << 60))
}

/// A counting semaphore for blocking threads.
pub struct Slots {
    free: std::sync::Mutex<usize>,
    cv: std::sync::Condvar,
}

impl Slots {
    pub fn new(n: usize) -> Slots {
        Slots { free: std::sync::Mutex::new(n.max(1)), cv: std::sync::Condvar::new() }
    }

    /// Waits for a slot; it is given back when the guard drops.
    pub fn acquire(&self) -> SlotGuard<'_> {
        let mut f = self.free.lock().unwrap_or_else(|e| e.into_inner());
        while *f == 0 {
            f = self.cv.wait(f).unwrap_or_else(|e| e.into_inner());
        }
        *f -= 1;
        SlotGuard(self)
    }
}

pub struct SlotGuard<'a>(&'a Slots);

impl Drop for SlotGuard<'_> {
    fn drop(&mut self) {
        *self.0.free.lock().unwrap_or_else(|e| e.into_inner()) += 1;
        self.0.cv.notify_one();
    }
}

/// A size in Spark's byte notation ("10g", "512m", "1024k", "100").
pub fn parse_bytes(s: &str) -> Option<u64> {
    let s = s.trim().to_ascii_lowercase();
    let idx = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let n: u64 = s[..idx].parse().ok()?;
    let mult = match s[idx..].trim() {
        "" | "b" => 1,
        "k" | "kb" => 1 << 10,
        "m" | "mb" => 1 << 20,
        "g" | "gb" => 1 << 30,
        "t" | "tb" => 1 << 40,
        _ => return None,
    };
    Some(n * mult)
}
