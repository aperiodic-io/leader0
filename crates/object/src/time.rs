//! When an object was last written, and the dates a store sends and is sent: a header's, a
//! list's and SigV4's.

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

    /// A header's date (`Fri, 24 May 2013 00:00:00 GMT`).
    pub fn parse_http(s: &str) -> Option<Time> {
        const MONTHS: [&str; 12] = [
            "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
        ];
        let mut w = s.split(' ');
        let weekday = w.next()?.strip_suffix(',')?;
        let (d, month, y, clock) = (w.next()?, w.next()?, w.next()?, w.next()?);
        let utc = matches!(w.next()?, "GMT" | "+0000");
        if weekday.len() != 3 || !utc || w.next().is_some() {
            return None;
        }
        let m = MONTHS.iter().position(|x| *x == month)? as i64 + 1;
        let day = number(d, d.len().clamp(1, 2))?;
        from_parts(number(y, 4)?, m, day, clock, 0)
    }

    /// A list's date (`2013-05-24T00:00:00.000Z`).
    pub fn parse_iso(s: &str) -> Option<Time> {
        let utc = s.strip_suffix('Z').or_else(|| s.strip_suffix("+00:00"))?;
        let (date, clock) = utc.split_once('T')?;
        let mut ymd = date.split('-');
        let (y, m, d) = (ymd.next()?, ymd.next()?, ymd.next()?);
        if ymd.next().is_some() {
            return None;
        }
        let (clock, millis) = match clock.split_once('.') {
            None => (clock, 0),
            Some((clock, f)) if !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()) => {
                let first = (f.bytes().chain([b'0'; 2])).take(3);
                (clock, first.fold(0, |n, b| n * 10 + i64::from(b - b'0')))
            }
            Some(_) => return None,
        };
        from_parts(number(y, 4)?, number(m, 2)?, number(d, 2)?, clock, millis)
    }
}

/// A number of exactly `digits` digits.
fn number(s: &str, digits: usize) -> Option<i64> {
    let all = s.len() == digits && s.bytes().all(|b| b.is_ascii_digit());
    all.then(|| s.parse().ok())?
}

/// The instant of a date and a `HH:MM:SS`, in UTC, from 1970 on.
fn from_parts(y: i64, m: i64, d: i64, clock: &str, millis: i64) -> Option<Time> {
    let mut hms = clock.split(':').map(|x| number(x, 2));
    let (h, min, s) = (hms.next()??, hms.next()??, hms.next()??);
    let valid = y >= 1970 && (1..=12).contains(&m) && h < 24 && min < 60 && s < 61;
    if !valid || hms.next().is_some() {
        return None;
    }
    let day = days(y, m, d);
    // (a day the month has not is another day's number)
    if civil(day) != (y, m, d) {
        return None;
    }
    let secs = day * 86_400 + h * 3600 + min * 60 + s;
    Some(Time(secs * 1000 + millis))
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

#[cfg(test)]
mod props {
    use super::*;
    use chrono::{DateTime, SecondsFormat, TimeZone, Utc};
    use proptest::prelude::*;

    /// 1970-01-01 through 9999-12-31, in milliseconds.
    const LAST: i64 = 253_402_300_799_999;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        /// Why: the dates are signed, and are what retention reads an object's age from: ours
        /// are the ones `chrono`, which the library used, writes and reads.
        #[test]
        fn dates_are_written_and_read_as_chrono_does(ms in 0i64..=LAST) {
            let theirs: DateTime<Utc> = Utc.timestamp_millis_opt(ms).unwrap();
            prop_assert_eq!(Time(ms).sigv4(), theirs.format("%Y%m%dT%H%M%SZ").to_string());
            let list = theirs.to_rfc3339_opts(SecondsFormat::Millis, true);
            prop_assert_eq!(Time::parse_iso(&list), Some(Time(ms)));
            let header = theirs.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
            prop_assert_eq!(Time::parse_http(&header), Some(Time(ms - ms % 1000)));
        }

        /// Why: a date that is none (a 30th of February) must not be read as some other day.
        #[test]
        fn a_day_the_month_has_not_is_refused(y in 1970i64..2400, m in 1i64..=12, d in 28i64..=32) {
            let theirs = chrono::NaiveDate::from_ymd_opt(y as i32, m as u32, d as u32);
            let ours = Time::parse_iso(&format!("{y:04}-{m:02}-{d:02}T00:00:00Z"));
            prop_assert_eq!(ours.is_some(), theirs.is_some());
        }

        #[test]
        fn anything_is_read_or_refused(s in any::<String>(), near in "[-0-9TZ:. ,A-Za-z+]{0,40}") {
            for s in [s, near] {
                let _ = (Time::parse_iso(&s), Time::parse_http(&s));
            }
        }
    }

    /// Why: a server that writes UTC another way, or a day in one digit, is read, as the
    /// library read it: a date refused fails the whole GET or list.
    #[test]
    fn the_other_ways_of_writing_utc_are_read() {
        let day = Time::parse_iso("2013-05-01T00:00:00.000Z").unwrap();
        for s in [
            "Wed, 01 May 2013 00:00:00 +0000",
            "Wed, 1 May 2013 00:00:00 GMT",
        ] {
            assert_eq!(Time::parse_http(s), Some(day), "{s}");
        }
        assert_eq!(Time::parse_iso("2013-05-01T00:00:00+00:00"), Some(day));
    }

    /// Why: the last day of a 400-year cycle, a leap day of a year divisible by 400, is the
    /// one day the era's arithmetic turns on: a signature dated on it is dated right.
    #[test]
    fn the_leap_day_of_a_400_year_cycle_is_its_own() {
        for (iso, signed) in [
            ("2000-02-29T12:00:00Z", "20000229T120000Z"),
            ("2000-03-01T00:00:00Z", "20000301T000000Z"),
            ("2400-02-29T23:59:59Z", "24000229T235959Z"),
        ] {
            let t = Time::parse_iso(iso).unwrap();
            assert_eq!(t.sigv4(), signed, "{iso}");
        }
    }

    /// Why: only the forms a store sends are read; another is an error, not a guess.
    #[test]
    fn other_forms_are_refused() {
        for s in [
            "2013-05-24T00:00:00",
            "2013-05-24 00:00:00Z",
            "2013-05-24T00:00Z",
            "2013-05-24T00:00:00:00Z",
            "2013-05-24T24:00:00Z",
            "2013-05-24T00:60:00Z",
            "2013-05-24T00:00:61Z",
            "2013-05-24T00:00:00.xZ",
            "2013-05-24-01T00:00:00Z",
            "+2013-05-24T00:00:00Z",
            "2013-+5-24T00:00:00Z",
            "1969-12-31T23:59:59Z",
        ] {
            assert_eq!(Time::parse_iso(s), None, "{s}");
        }
        for s in [
            "24 May 2013 00:00:00 GMT",
            "Fri, 24 May 2013 00:00:00 +0100",
            "Fri, 24 May 2013 00:00:00",
            "Fri, 24 Mai 2013 00:00:00 GMT",
            "Fri, 30 Feb 2013 00:00:00 GMT",
            "Fri, 24 May 2013 00:00:00 GMT more",
        ] {
            assert_eq!(Time::parse_http(s), None, "{s}");
        }
    }
}
