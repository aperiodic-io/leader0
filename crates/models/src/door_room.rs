//! The door's room for requests in flight (`Http::body`, `Config::inflight_bytes`), against
//! clients that send a request's head, saying a length, and no body (which must not hold
//! another append), and honest clients whose bodies come in parts.
//!
//! A request takes room (`Meter::admit`, first come first served: one that does not fit waits,
//! and those behind it wait behind it), and its body must come within `body_timeout` of its head
//! (408 past it); one that waits for room is told to come back (503) past its wait. Time is in
//! ticks; a deadline that is due fires before time moves on, in any order with the other steps
//! due at the same tick (two timers of one length, started a moment apart, fire in either order
//! on a loaded runner), and a step that can be taken is taken before time moves on.
//!
//! How room is taken (`Room`), and what each is for:
//! - `ForLength`: for the length the head said, before any of the body (as the door first did). A
//!   head with no body holds it all until its `body_timeout`, and a request behind it waits as
//!   long and is refused (`MC_door_room_room_for_length`); a longer wait for room does not save
//!   it, as heads queued ahead hold the room one after the other (`MC_door_room_wait_longer`).
//! - `PerPart`: for each part of a body as it comes, holding the parts before it (a first
//!   try). Hold and wait: two bodies that interleave each hold part of the room and wait for
//!   the rest, and neither gets it (`MC_door_room_per_part`).
//! - `FirstPart`: for the whole length, at once, when the first part comes (`Http::body`). A
//!   head with no body holds none, and a body that has begun never waits holding room.
//!
//! A request may need more room once its body is in (`extra`): what a gzip body may inflate to
//! (`otlp::post`), an AG-UI post's events as each is appended (`agui::post`, `Http::owned_as`).
//! How it is taken (`Extra`):
//! - `WithFirst`: with the body's, in the one admission at its first part (`Http::body`'s
//!   `more`).
//! - `After`: after it, holding the body's (the door's own routes did): two such requests each
//!   hold their body's room and wait for the rest (`MC_door_room_extra_after`).
//! - `Try`: after it, as the body says how much (an OTLP protobuf body's values as they decode,
//!   `otlp::Left`), never waiting: with no room for it the request gives back what it holds and
//!   is told to come back (`Req::Back`, 503). Room for the most a protobuf body may decode to,
//!   taken with the body's, would hold nearly all of the budget for each.
//! - `Uncounted`: not at all (as OTLP's protobuf route did): what the requests build outgrows
//!   the budget (`MC_door_room_extra_uncounted`, `Bounded`).
//!
//! Invariant `NotStarved`: a request whose body comes (a ready request, an honest sender) is never
//! refused after a wait. `Progress`: one told to come back at once (`Try`) is so because
//! another held the room, and one is served: they do not turn each other away for ever.
//!
//! What a request holds once its body is in is the memory its parse builds (`Parsing`: a JSON
//! body is built as a `Value` of ~100 times its length, and its room is that many times its
//! length: `JSON_FACTOR`). `hold` (`Http::body_of`'s permit, kept by the caller until it has
//! answered): the room is held while it parses. Given back with the body (the door's own before,
//! `MC_door_room_release_at_body`), the room of a request that parses is free to the next,
//! and bodies in memory outgrow the budget: invariant `Bounded`, the memory of the requests that
//! hold room or parse is at most the budget.
//!
//! A request may be answered long after it is parsed: an A2A send that waits, or a stream,
//! follows its task (`Req::Following`, `a2a::Follow`), in its body's own room, a unit
//! (`Http::shrink`). `let_go`: it holds nothing parsed meanwhile, neither its message nor its
//! task (the task's state alone; a wait reads the task again for its answer). Holding them, as
//! the A2A door did, is `MC_door_room_follow_whole` (`Bounded`): 8 waits of 420 KB held 3 MB of
//! room and 1 GB of memory. (Room taken for the task instead would keep out the update that
//! ends it.)
//!
//! Not modelled: a sender that trickles its body, which holds its room until its `body_timeout`
//! as a head once did; the node's half of the room for bodies on their way (`Meter::unread`)
//! is not the door's.

use crate::checker::{Case, Model, check_safety};

const MAX: usize = 3;
/// `body_timeout`, in ticks.
const HOLD: u8 = 2;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Room {
    ForLength,
    PerPart,
    FirstPart,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Extra {
    WithFirst,
    After,
    Try,
    Uncounted,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Kind {
    /// Says a length and sends no body.
    Head,
    /// Sends its body of `len` parts, one a step, as room lets it.
    Sender,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Req {
    Unsent,
    /// Its head came at tick `.0`; `.1` parts of its body came; it holds `.2` units of room, and
    /// waits for room since tick `.3`, if it does.
    Open(u8, u8, u8, Option<u8>),
    /// Its body is in and it parses, in memory of `.0` units, holding room of `.1` of them.
    Parsing(u8, u8),
    /// Stored, it follows its task, in memory of `.0` units, holding room of one.
    Following(u8),
    /// Answered: served, or a head's 408.
    Done,
    /// Told to come back (503), or 408 with its body on its way.
    Refused,
    /// Told to come back at once (503), its body in: no room for its extra (`Extra::Try`).
    Back,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct St {
    t: u8,
    req: [Req; MAX],
    /// Who waits for room, first come first served.
    queue: [Option<u8>; MAX],
}

struct DoorRoom {
    budget: u8,
    /// Each request: its kind and the length it says (in units, one a part).
    reqs: [(Kind, u8); MAX],
    room: Room,
    /// A wait for room of twice `body_timeout`, not one.
    wait_longer: bool,
    /// The room a sender needs once its body is in, and how it is taken.
    extra: u8,
    how: Extra,
    /// The room is held while the request parses (`Http::body_of`), not given back with its body.
    hold: bool,
    /// A sender of more than one unit then follows its task, as large as what it parsed.
    follows: bool,
    /// What it follows with is let go: one unit of memory, its body's.
    let_go: bool,
}

impl DoorRoom {
    /// Two heads of the whole budget, then a ready request of one unit.
    fn heads(room: Room) -> Self {
        Self {
            budget: 2,
            reqs: [(Kind::Head, 2), (Kind::Head, 2), (Kind::Sender, 1)],
            room,
            wait_longer: false,
            extra: 0,
            how: Extra::WithFirst,
            hold: true,
            follows: false,
            let_go: true,
        }
    }

    /// Two honest senders of three quarters of the budget each, then a ready request.
    fn senders(room: Room) -> Self {
        Self {
            budget: 4,
            reqs: [(Kind::Sender, 3), (Kind::Sender, 3), (Kind::Sender, 1)],
            room,
            wait_longer: false,
            extra: 0,
            how: Extra::WithFirst,
            hold: true,
            follows: false,
            let_go: true,
        }
    }

    /// Two senders of half the budget that need as much again once their body is in (a gzip
    /// body inflated, an AG-UI post's events), then a ready request.
    fn inflating(how: Extra) -> Self {
        Self {
            budget: 4,
            reqs: [(Kind::Sender, 2), (Kind::Sender, 2), (Kind::Sender, 1)],
            room: Room::FirstPart,
            wait_longer: false,
            extra: 2,
            how,
            hold: true,
            follows: false,
            let_go: true,
        }
    }

    /// Two inflating senders that then follow their tasks, and a ready request.
    fn following(let_go: bool) -> Self {
        Self {
            follows: true,
            let_go,
            ..Self::inflating(Extra::WithFirst)
        }
    }

    fn wait(&self) -> u8 {
        match self.wait_longer {
            true => 2 * HOLD,
            false => HOLD,
        }
    }

    /// The memory request `i` comes to once its body is in and it parses.
    fn whole(&self, i: usize) -> u8 {
        let len = self.reqs[i].1.min(self.budget);
        match len > 1 {
            true => (len + self.extra).min(self.budget),
            false => len,
        }
    }

    /// The room request `i`, with `sent` parts come and holding `held`, must take before its
    /// next step: none if it needs none.
    fn need(&self, i: usize, sent: u8, held: u8) -> u8 {
        let (kind, len) = self.reqs[i];
        let len = len.min(self.budget);
        // (all a sender holds once its body is in: the extra too, the budget at most, as
        // `admit`; a ready request of one unit needs none)
        let whole = self.whole(i);
        match (self.room, kind) {
            (Room::ForLength, _) => len - held,
            (Room::PerPart, Kind::Sender) if sent < len => 1,
            (Room::FirstPart, Kind::Sender) if sent == 0 => match self.how {
                Extra::WithFirst => whole,
                _ => len,
            },
            (_, Kind::Sender) if sent == len && self.how != Extra::Uncounted => whole - held,
            _ => 0,
        }
    }

    /// The room held: by each request of its body, and by one that parses (`Parsing`'s `.1`).
    fn held(s: &St) -> u8 {
        (s.req.iter())
            .filter_map(|r| match r {
                Req::Open(_, _, n, _) | Req::Parsing(_, n) => Some(*n),
                Req::Following(_) => Some(1),
                _ => None,
            })
            .sum()
    }

    /// The memory in use: what each request holds of its room, and what each that parses has
    /// built, held or not.
    fn resident(s: &St) -> u8 {
        (s.req.iter())
            .filter_map(|r| match r {
                Req::Open(_, _, n, _) | Req::Parsing(n, _) | Req::Following(n) => Some(*n),
                _ => None,
            })
            .sum()
    }

    fn dequeue(s: &mut St, i: usize) {
        let q: Vec<u8> = (s.queue.iter().flatten().copied())
            .filter(|&x| x as usize != i)
            .collect();
        s.queue = [None; MAX];
        for (k, x) in q.into_iter().enumerate() {
            s.queue[k] = Some(x);
        }
    }

    fn enqueue(s: &mut St, i: usize) {
        let n = s.queue.iter().flatten().count();
        s.queue[n] = Some(i as u8);
    }

    /// The deadlines due now: a body's (408) and a wait for room's (503).
    fn due(&self, s: &St) -> Vec<usize> {
        (0..MAX)
            .filter(|&i| match s.req[i] {
                Req::Open(head, _, _, waits) => {
                    s.t >= head + HOLD || waits.is_some_and(|w| s.t >= w + self.wait())
                }
                _ => false,
            })
            .collect()
    }
}

impl Model for DoorRoom {
    type State = St;

    fn init(&self) -> Vec<St> {
        vec![St {
            t: 0,
            req: [Req::Unsent; MAX],
            queue: [None; MAX],
        }]
    }

    fn next(&self, s: &St, out: &mut Vec<St>) {
        let mut stepped = false;
        // a request's head comes: in the order given (each after the one before)
        if let Some(i) = (0..MAX).find(|&i| s.req[i] == Req::Unsent) {
            let mut ns = *s;
            ns.req[i] = Req::Open(s.t, 0, 0, None);
            out.push(ns);
            stepped = true;
        }
        for i in 0..MAX {
            let Req::Open(head, sent, held, waits) = s.req[i] else {
                continue;
            };
            let (kind, len) = self.reqs[i];
            let need = self.need(i, sent, held);
            if need > 0 && sent == len && self.how == Extra::Try {
                // it takes its extra if there is room and no one waits for it, or comes back
                let mut ns = *s;
                let fits = Self::held(s) + need <= self.budget && s.queue[0].is_none();
                ns.req[i] = match fits {
                    true => Req::Open(head, sent, held + need, None),
                    false => Req::Back,
                };
                out.push(ns);
                stepped = true;
            } else if need > 0 && waits.is_none() {
                // it asks for room, behind whoever waits already
                let mut ns = *s;
                ns.req[i] = Req::Open(head, sent, held, Some(s.t));
                Self::enqueue(&mut ns, i);
                out.push(ns);
                stepped = true;
            } else if need > 0 {
                // the first that waits is given its room once it fits
                if s.queue[0] == Some(i as u8) && Self::held(s) + need <= self.budget {
                    let mut ns = *s;
                    Self::dequeue(&mut ns, i);
                    // (taken for its next part, the part comes with it; once its body is in,
                    // for what it needs then)
                    let after = match (self.room, sent < len) {
                        (Room::PerPart | Room::FirstPart, true) => sent + 1,
                        _ => sent,
                    };
                    ns.req[i] = Req::Open(head, after, held + need, None);
                    out.push(ns);
                    stepped = true;
                }
            } else if kind == Kind::Sender {
                // the next part of its body comes; with all of it in and its room, it parses
                // (`Parsing`), and is answered after, giving its room back
                let mut ns = *s;
                ns.req[i] = match sent == len {
                    true => {
                        // (what it holds, or, its extra not counted, what it comes to)
                        let built = held.max(self.whole(i));
                        Req::Parsing(built, if self.hold { held } else { 0 })
                    }
                    false => Req::Open(head, sent + 1, held, None),
                };
                out.push(ns);
                stepped = true;
            }
        }
        // a request that parses is answered, or follows its task and is answered then
        for i in 0..MAX {
            if let Req::Parsing(..) | Req::Following(_) = s.req[i] {
                let mut ns = *s;
                ns.req[i] = match s.req[i] {
                    Req::Parsing(n, _) if self.follows && self.reqs[i].1 > 1 => {
                        Req::Following(if self.let_go { 1 } else { n })
                    }
                    _ => Req::Done,
                };
                out.push(ns);
                stepped = true;
            }
        }
        // a deadline due fires: a head's 408, a body's or a wait's refusal
        let due = self.due(s);
        for &i in &due {
            let mut ns = *s;
            Self::dequeue(&mut ns, i);
            ns.req[i] = match self.reqs[i].0 {
                Kind::Head => Req::Done,
                Kind::Sender => Req::Refused,
            };
            out.push(ns);
        }
        // time moves on once nothing is due and nothing else can be done (bounded: past every
        // deadline there is nothing new)
        if due.is_empty() && !stepped && s.t < 4 * HOLD + self.wait() {
            let mut ns = *s;
            ns.t += 1;
            out.push(ns);
        }
    }

    fn check_inv(&self, s: &St, has_next: bool) -> Result<(), &'static str> {
        if s.req.contains(&Req::Refused) {
            return Err("NotStarved");
        }
        if Self::resident(s) > self.budget {
            return Err("Bounded");
        }
        if !has_next && s.req.contains(&Req::Back) && !s.req.contains(&Req::Done) {
            return Err("Progress");
        }
        Ok(())
    }
}

pub fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "door_room/MC_door_room",
            spec: "DoorRoom",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&DoorRoom::heads(Room::FirstPart)),
        },
        Case {
            name: "door_room/MC_door_room_senders",
            spec: "DoorRoom",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&DoorRoom::senders(Room::FirstPart)),
        },
        Case {
            name: "door_room/MC_door_room_room_for_length",
            spec: "DoorRoom",
            source_file: file!(),
            expect: Some("NotStarved"),
            nightly: false,
            run: || check_safety(&DoorRoom::heads(Room::ForLength)),
        },
        Case {
            name: "door_room/MC_door_room_wait_longer",
            spec: "DoorRoom",
            source_file: file!(),
            expect: Some("NotStarved"),
            nightly: false,
            run: || {
                check_safety(&DoorRoom {
                    wait_longer: true,
                    ..DoorRoom::heads(Room::ForLength)
                })
            },
        },
        Case {
            name: "door_room/MC_door_room_extra",
            spec: "DoorRoom",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&DoorRoom::inflating(Extra::WithFirst)),
        },
        Case {
            name: "door_room/MC_door_room_extra_after",
            spec: "DoorRoom",
            source_file: file!(),
            expect: Some("NotStarved"),
            nightly: false,
            run: || check_safety(&DoorRoom::inflating(Extra::After)),
        },
        Case {
            name: "door_room/MC_door_room_extra_try",
            spec: "DoorRoom",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&DoorRoom::inflating(Extra::Try)),
        },
        Case {
            name: "door_room/MC_door_room_extra_uncounted",
            spec: "DoorRoom",
            source_file: file!(),
            expect: Some("Bounded"),
            nightly: false,
            run: || check_safety(&DoorRoom::inflating(Extra::Uncounted)),
        },
        Case {
            name: "door_room/MC_door_room_release_at_body",
            spec: "DoorRoom",
            source_file: file!(),
            expect: Some("Bounded"),
            nightly: false,
            run: || {
                check_safety(&DoorRoom {
                    hold: false,
                    ..DoorRoom::inflating(Extra::WithFirst)
                })
            },
        },
        Case {
            name: "door_room/MC_door_room_follow",
            spec: "DoorRoom",
            source_file: file!(),
            expect: None,
            nightly: false,
            run: || check_safety(&DoorRoom::following(true)),
        },
        Case {
            name: "door_room/MC_door_room_follow_whole",
            spec: "DoorRoom",
            source_file: file!(),
            expect: Some("Bounded"),
            nightly: false,
            run: || check_safety(&DoorRoom::following(false)),
        },
        Case {
            name: "door_room/MC_door_room_per_part",
            spec: "DoorRoom",
            source_file: file!(),
            expect: Some("NotStarved"),
            nightly: false,
            run: || check_safety(&DoorRoom::senders(Room::PerPart)),
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_body_that_comes_is_given_room_and_each_other_rule_starves_one() {
        let first = [
            DoorRoom::heads(Room::FirstPart),
            DoorRoom::senders(Room::FirstPart),
            DoorRoom::inflating(Extra::WithFirst),
            DoorRoom::inflating(Extra::Try),
            DoorRoom::following(true),
        ];
        let reached: Vec<_> = (first.iter())
            .map(|m| {
                let r = check_safety(m);
                assert_eq!(r.violated, None, "{:?}", m.reqs);
                r.distinct
            })
            .collect();
        // (the states each reaches: a change to the model's steps shows here)
        assert_eq!(reached, [21, 238, 163, 338, 202]);
        let starved = [
            DoorRoom::heads(Room::ForLength),
            DoorRoom {
                wait_longer: true,
                ..DoorRoom::heads(Room::ForLength)
            },
            DoorRoom::senders(Room::PerPart),
            DoorRoom::inflating(Extra::After),
        ];
        // (the room given back with the body: the memory of what parses outgrows it)
        let released = DoorRoom {
            hold: false,
            ..DoorRoom::inflating(Extra::WithFirst)
        };
        assert_eq!(check_safety(&released).violated, Some("Bounded"));
        // (the extra not counted: the same)
        let uncounted = DoorRoom::inflating(Extra::Uncounted);
        assert_eq!(check_safety(&uncounted).violated, Some("Bounded"));
        let whole = DoorRoom::following(false);
        assert_eq!(check_safety(&whole).violated, Some("Bounded"));
        for m in starved {
            let rule = (m.room, m.wait_longer, m.how);
            assert_eq!(check_safety(&m).violated, Some("NotStarved"), "{rule:?}");
        }
    }

    /// Why: `MC_door_room_extra_after` fails `NotStarved` for its rule (a sender asks for its
    /// extra once its body is in, holding the body's room) only if the extra is asked for
    /// there and nowhere else: asked for mid-body too, it fails all the same, for another
    /// reason. And a ready request of one unit needs no extra, which is
    /// what lets it in beside two inflating senders.
    #[test]
    fn the_extra_is_asked_for_once_the_body_is_in_and_never_by_a_ready_request() {
        // (request 0: a sender of 2 units needing 2 more once its body is in; request 2: a
        // ready request of 1 unit)
        let after = DoorRoom::inflating(Extra::After);
        assert_eq!(after.need(0, 0, 0), 2, "the body's room, at its first part");
        assert_eq!(after.need(0, 1, 2), 0, "mid-body: nothing more");
        assert_eq!(after.need(0, 2, 2), 2, "its body in: the extra");
        assert_eq!(after.need(0, 2, 4), 0, "its extra held: nothing more");
        // (part by part: each part's room and, its body in, nothing more)
        let parts = DoorRoom::senders(Room::PerPart);
        assert_eq!(parts.need(0, 2, 2), 1, "its last part");
        assert_eq!(parts.need(0, 3, 3), 0, "its body in");
        // (an extra of another size than what is held: added to it, within the budget)
        let uneven = DoorRoom {
            extra: 1,
            ..DoorRoom::inflating(Extra::Try)
        };
        assert_eq!(check_safety(&uneven).violated, None);
        let mut held = DoorRoom::inflating(Extra::Try).init()[0];
        held.req[0] = Req::Open(0, 2, 2, None);
        let mut next = vec![];
        uneven.next(&held, &mut next);
        let took = next.iter().map(|s| s.req[0]).find(|r| *r != held.req[0]);
        assert_eq!(took, Some(Req::Open(0, 2, 3, None)), "its extra taken");
        let with_first = DoorRoom::inflating(Extra::WithFirst);
        assert_eq!(
            with_first.need(0, 0, 0),
            4,
            "the body's and the extra, at once"
        );
        assert_eq!(with_first.need(0, 1, 4), 0);
        assert_eq!(with_first.need(0, 2, 4), 0);
        for m in [after, with_first] {
            assert_eq!(m.need(2, 0, 0), 1, "a ready request: its one unit");
            assert_eq!(m.need(2, 1, 1), 0, "and nothing once it is in");
        }
    }
}
