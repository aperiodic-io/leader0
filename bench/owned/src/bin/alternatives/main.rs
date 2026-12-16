#[rustfmt::skip]
mod driver;
mod log;
mod multi;
mod queue;
mod register;
use owned_bench::measure;
fn main() {
    let mut args = std::env::args().skip(1);
    if let Some(kind) = args.next() {
        let n = args.next().unwrap().parse().unwrap();
        match kind.as_str() {
            "raft" => measure(&kind, n, |i| log::replica(1 + (i % 3) as u64)),
            "pnyx" => {
                let template = register::replica();
                measure(&kind, n, |_| template.clone())
            }
            "open" => measure(&kind, n, multi::replica(n)),
            "que" => measure(&kind, n, queue::replica),
            _ => panic!(),
        }
    } else {
        register::exercise();
        queue::exercise();
        log::exercise();
        multi::exercise();
    }
}
