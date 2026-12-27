// The C++ types without a node: what each throws, copies and frees (ASan and LSan watch the
// frees; the C client's own tests cover the wire under them).
#include <leader0.hpp>

#include <cstdio>
#include <cstdlib>
#include <cstring>

static int failed;
#define CHECK(c)                                                                                   \
    do {                                                                                           \
        if (!(c)) {                                                                                \
            std::fprintf(stderr, "%s:%d: CHECK(%s) failed\n", __FILE__, __LINE__, #c);             \
            failed = 1;                                                                            \
        }                                                                                          \
    } while (0)

template <class F> static leader0::Status thrown(F f) {
    try {
        f();
    } catch (const leader0::Error &e) {
        return e.code();
    }
    return leader0::Status::Ok;
}

// A feed whose read ends in `feed_says` after a push that held no event for the caller: the events are
// none, their memory is there (l0_tail_open and the others here: the linker's --wrap, CMakeLists.txt).
static bool feeds;
static l0_status feed_says;
extern "C" {
l0_status __real_l0_tail_open(l0_client *, const char *, const l0_cursor *, l0_tail **);
l0_status __wrap_l0_tail_open(l0_client *c, const char *s, const l0_cursor *at, l0_tail **out) {
    if (!feeds) return __real_l0_tail_open(c, s, at, out);
    *out = nullptr;
    return L0_OK;
}
l0_status __wrap_l0_tail_next(l0_tail *, int, l0_events *out) {
    out->mem_ = static_cast<std::uint8_t *>(std::malloc(16));
    return feed_says;
}
l0_status __wrap_l0_follow_open(l0_client *, const char *const *, std::size_t, l0_follow **out) {
    *out = nullptr;
    return L0_OK;
}
l0_status __wrap_l0_follow_next(l0_follow *, int, l0_events *out, l0_changed *, int *got) {
    *got = 0;
    return __wrap_l0_tail_next(nullptr, 0, out);
}
}

// Why: a feed is read for as long as a program runs: a read that gives nothing must free what it took.
static void a_feed_s_read_frees_what_it_took(leader0::Client &c) {
    using std::chrono::milliseconds;
    feeds = true;
    auto t = c.tail("s");
    auto f = c.follow({"s"});
    feed_says = L0_TIMEOUT;
    CHECK(t.next(milliseconds(0)).empty());
    CHECK(f.next(milliseconds(0)).first.empty());
    feed_says = L0_IO;
    CHECK(thrown([&] { t.next(milliseconds(0)); }) == leader0::Status::Io);
    CHECK(thrown([&] { f.next(milliseconds(0)); }) == leader0::Status::Io);
    feeds = false;
}

int main() {
    using leader0::Status;
    // bad addresses, and no nodes
    CHECK(thrown([] { leader0::Client({"127.0.0.1:1"}, "t"); }) == Status::Invalid);
    CHECK(thrown([] { leader0::Client({}, "t"); }) == Status::Invalid);

    // a cursor copies, and its copy is its own
    leader0::Cursor a;
    a.set("w", 1, 5);
    leader0::Cursor b = a;
    b.set("w", 1, 9);
    b.set("v", 2, 0);
    CHECK(a.get("w", 1) == 5u && b.get("w", 1) == 9u && a.size() == 1 && b.size() == 2);
    CHECK(!a.get("w", 2).has_value());
    CHECK(thrown([&] { a.set("", 1, 0); }) == Status::Invalid);
    a = b;
    CHECK(a.size() == 2 && a.entries()[1].writer == "v");
    leader0::Cursor moved = std::move(b);
    CHECK(moved.size() == 2);

    // a dedup id travels as itself up to 1024 bytes, else as its 16-byte xxh3-128
    CHECK(leader0::dedup_key("trade-1") == "trade-1");
    CHECK(leader0::dedup_key(std::string(2000, '\7')).size() == 16);
    CHECK(leader0::dedup_key("").empty());

    // nobody there: an append is never sent (Io), and its message says where
    leader0::Options o;
    o.rpc_timeout = std::chrono::milliseconds(100);
    o.append_deadline = std::chrono::milliseconds(300);
    leader0::Client c({"tcp://127.0.0.1:1"}, "tok", o);
    try {
        c.append("s", "w", 1, 0, {{1, "", "x"}});
        CHECK(false);
    } catch (const leader0::Error &e) {
        CHECK(e.code() == Status::Io && !e.refused() && !e.outcome_unknown());
        CHECK(std::strstr(e.what(), "127.0.0.1:1") != nullptr);
    }
    CHECK(thrown([&] { c.append("", "w", 1, 0, {{1, "", "x"}}); }) == Status::Invalid);
    std::vector<leader0::BatchIn> many(2);
    many[0] = {"s", "w", 1, 0, {{1, "", "x"}}, Status::Ok};
    many[1] = {"", "w", 1, 0, {{1, "", "x"}}, Status::Ok};
    c.append_many(many);
    CHECK(many[0].status == Status::Io && many[1].status == Status::Invalid);
    auto p = c.producer("s", "w");
    CHECK(p.next_seq() == 0 && p.epoch() > 0 && !p.full());
    p.send(1, "id", "x");
    p.put(1, "k", "v");
    p.flush(); // (queued: it does not wait for its ack)
    CHECK(p.in_flight() == 1);
    CHECK(thrown([&] { p.sync(); }) == Status::Io);
    CHECK(thrown([&] { p.put(1, std::string(1025, 'k'), "v"); }) == Status::Invalid);
    auto at = c.producer_at("s", "w", 7, 100);
    CHECK(at.epoch() == 7 && at.next_seq() == 100);
    auto r = c.consumer_at("s", a);
    CHECK(r.cursor().size() == 2);
    CHECK(thrown([&] { r.commit(); }) == Status::Invalid);
    CHECK(thrown([&] { r.poll(); }) != Status::Ok);
    CHECK(thrown([&] { c.consumer("s", "", leader0::Start::CommittedOrEnd); }) == Status::Invalid);
    CHECK(thrown([&] { c.tail("s"); }) != Status::Ok);
    CHECK(thrown([&] { c.streams(); }) != Status::Ok);
    CHECK(thrown([&] { c.deleted_below("s"); }) != Status::Ok);
    CHECK(c.preferred("s") == 0);
    a_feed_s_read_frees_what_it_took(c);
    if (failed) return 1;
    std::printf("cpp test_unit: ok\n");
    return 0;
}
