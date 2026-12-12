use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) fn micros(t: SystemTime) -> Option<u64> {
    t.duration_since(UNIX_EPOCH)
        .ok()?
        .as_micros()
        .try_into()
        .ok()
}

pub(crate) fn contains(start: SystemTime, end: SystemTime, [lo, hi]: [u64; 2]) -> bool {
    micros(start)
        .zip(micros(end))
        .is_some_and(|(s, e)| s <= lo && lo <= hi && hi <= e)
}
