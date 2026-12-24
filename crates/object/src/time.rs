//! The dates a store sends: a header's (`Fri, 24 May 2013 00:00:00 GMT`), a list's
//! (`2013-05-24T00:00:00.000Z`), and SigV4's (`20130524T000000Z`).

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

    /// `YYYYMMDDTHHMMSSZ`.
    pub fn sigv4(self) -> String {
        let secs = self.0.div_euclid(1000);
        let (y, m, d) = civil(secs.div_euclid(86_400));
        let s = secs.rem_euclid(86_400);
        format!(
            "{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z",
            s / 3600,
            s / 60 % 60,
            s % 60
        )
    }

    fn from_parts(y: i64, m: i64, d: i64, clock: &str, millis: i64) -> Option<Time> {
        let mut hms = clock.split(':').map(|x| x.parse::<i64>().ok());
        let (h, min, s) = (hms.next()??, hms.next()??, hms.next()??);
        let valid = (1970..=9999).contains(&y)
            && (1..=12).contains(&m)
            && (1..=31).contains(&d)
            && (0..24).contains(&h)
            && (0..60).contains(&min)
            && (0..61).contains(&s);
        if !valid || hms.next().is_some() {
            return None;
        }
        let secs = days(y, m, d) * 86_400 + h * 3600 + min * 60 + s;
        Some(Time(secs * 1000 + millis))
    }

    pub fn parse_http(s: &str) -> Option<Time> {
        let mut w = s.split_ascii_whitespace();
        let (_, d, month, y, clock) = (w.next()?, w.next()?, w.next()?, w.next()?, w.next()?);
        const MONTHS: [&str; 12] = [
            "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
        ];
        let m = MONTHS.iter().position(|x| *x == month)? as i64 + 1;
        Time::from_parts(y.parse().ok()?, m, d.parse().ok()?, clock, 0)
    }

    pub fn parse_iso(s: &str) -> Option<Time> {
        let (date, clock) = s.strip_suffix('Z')?.split_once('T')?;
        let mut ymd = date.split('-').map(|x| x.parse::<i64>().ok());
        let (y, m, d) = (ymd.next()??, ymd.next()??, ymd.next()??);
        let (clock, fraction) = clock.split_once('.').unwrap_or((clock, ""));
        if !fraction.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let millis = format!("{fraction:0<3}").get(..3)?.parse().ok()?;
        Time::from_parts(y, m, d, clock, millis)
    }
}

/// Days since 1970-01-01 of a civil date (Howard Hinnant's algorithm).
fn days(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The civil date of a day since 1970-01-01.
fn civil(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}
