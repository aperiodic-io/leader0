# leader0-client for C++ (libleader0-client++)

C++17 types over [libleader0-client](../c/README.md), the C client: RAII handles, `std::string` and
`std::vector`, and errors as exceptions. It wraps the C client rather than implementing the
protocol again, so the wire has one implementation in C and C++, with one set of conformance
tests, property tests and fuzz targets under both; what C++ adds is ownership and types.

```sh
cmake -S clients/cpp -B build && cmake --build build && cmake --install build   # builds libleader0-client with it
c++ -std=c++17 app.cpp $(pkg-config --cflags --libs leader0-client++)   # #include <leader0.hpp>
```

With libleader0-client installed already: `-DLEADER0_SYSTEM_C=ON`.

A release's sources are `leader0-client-cpp-<version>.tar.gz` on its
[GitHub release](https://github.com/aperiodic-io/leader0/releases), checked by its `SHA256SUMS`: it
holds this directory (`cpp/`) and the C client beside it (`c/`), built with
`cmake -S leader0-client-cpp-<version>/cpp -B build`.

```cpp
#include <leader0.hpp>

leader0::Client c({"tcp://10.0.0.1:7000", "tcp://10.0.0.2:7000"}, token);
auto p = c.producer("raw.trades.x", "feed-a");
p.send(time_us, "trade-1", payload);
p.flush();   // sent: up to 128 batches wait for their acks at once
p.sync();    // every one acknowledged

auto r = c.consumer("raw.trades.x", "archiver", leader0::Start::CommittedOrBeginning);
for (auto ev = r.poll(); !ev.empty(); ev = r.poll())
    for (const auto &e : ev) handle(e.payload);
r.commit();

auto tail = c.tail("raw.trades.x", r.cursor());
for (;;) for (const auto &e : tail.next(std::chrono::seconds(1))) handle(e.payload);
```

- `Client`, `Producer`, `Consumer`, `Tail`, `Follow`, `Owner` move and do not copy; a `Cursor`
  copies.
- Every failure throws `leader0::Error`: `code()` is the C status, `refused()` and
  `outcome_unknown()` what the Go and Rust SDKs name so, and an owner's `refusal()` and `at()`
  ("fenced" by an owner of `at()`, ...). `Tail::next` returns nothing on its wait's timeout.
- A client is one thread's, as the C one is.

[`examples/tail.cpp`](examples/tail.cpp) appends and follows a stream.

Tests: `tests/test_unit.cpp` (the types without a node, under ASan and UBSan) and
`tests/test_acceptance.cpp` (a real `leader0-node`: produce, tail, a group's position and
rewind, a refused retry, an owned stream's takeover fencing its owner, streams and a delete).
`clients/c/ci.sh` runs them with the C client's.
