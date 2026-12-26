//! When an object was last written.

/// An instant, in milliseconds since the epoch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Time(pub i64);

impl Time {
    pub fn timestamp_millis(self) -> i64 {
        self.0
    }

    pub fn of(t: std::time::SystemTime) -> Time {
        let ms = match t.duration_since(std::time::UNIX_EPOCH) {
            Ok(d) => d.as_millis() as i64,
            Err(e) => -(e.duration().as_millis() as i64),
        };
        Time(ms)
    }
}
