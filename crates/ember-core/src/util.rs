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
