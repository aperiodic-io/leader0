#include <leader0.hpp>

#include <cstdlib>

namespace leader0 {
namespace {

[[noreturn]] void raise(l0_status st, const l0_client *c) {
    std::string why = c && *l0_errmsg(c) ? l0_errmsg(c) : l0_status_name(st);
    if (st == L0_NOMEM) throw std::bad_alloc();
    throw Error(static_cast<Status>(st), why);
}

void check(l0_status st, const l0_client *c) {
    if (st != L0_OK) raise(st, c);
}

const uint8_t *bytes(std::string_view s) { return reinterpret_cast<const uint8_t *>(s.data()); }

std::vector<l0_event_in> events_in(const std::vector<EventIn> &ev) {
    std::vector<l0_event_in> in;
    in.reserve(ev.size());
    for (const auto &e : ev) in.push_back({e.time_us, bytes(e.key), e.key.size(), bytes(e.payload), e.payload.size()});
    return in;
}

// the events read, copied out of what the C client holds, which it then frees
std::vector<Event> take(l0_events &ev) {
    std::vector<Event> out;
    out.reserve(ev.n);
    for (std::size_t i = 0; i < ev.n; i++) {
        const l0_event &e = ev.ev[i];
        out.push_back({e.stream, e.writer, e.epoch, e.seq, e.time_us,
                       std::string(reinterpret_cast<const char *>(e.key), e.key_len),
                       std::string(reinterpret_cast<const char *>(e.payload), e.payload_len)});
    }
    l0_events_free(&ev);
    return out;
}

} // namespace

Cursor::Cursor() : c_(l0_cursor_new()) {
    if (!c_) throw std::bad_alloc();
}
Cursor::Cursor(const Cursor &o) : c_(l0_cursor_clone(o.c_.get())) {
    if (!c_) throw std::bad_alloc();
}
Cursor::Cursor(const l0_cursor *c) : c_(l0_cursor_clone(c)) {
    if (!c_) throw std::bad_alloc();
}

std::vector<Cursor::Entry> Cursor::entries() const {
    std::vector<Entry> out;
    for (std::size_t i = 0; i < size(); i++) {
        const char *w;
        std::uint64_t e, s;
        l0_cursor_entry(c_.get(), i, &w, &e, &s);
        out.push_back({w, e, s});
    }
    return out;
}

std::optional<std::uint64_t> Cursor::get(const std::string &writer, std::uint64_t epoch) const {
    std::uint64_t seq;
    if (!l0_cursor_get(c_.get(), writer.c_str(), epoch, &seq)) return std::nullopt;
    return seq;
}

void Cursor::set(const std::string &writer, std::uint64_t epoch, std::uint64_t seq) {
    check(l0_cursor_set(c_.get(), writer.c_str(), epoch, seq), nullptr);
}

void Producer::send(std::uint64_t time_us, std::string_view id, std::string_view payload) {
    check(l0_producer_send(p_.get(), time_us, id.data(), id.size(), payload.data(), payload.size()), c_);
}

void Producer::put(std::uint64_t time_us, std::string_view key, std::string_view payload) {
    check(l0_producer_put(p_.get(), time_us, key.data(), key.size(), payload.data(), payload.size()), c_);
}

void Producer::flush() { check(l0_producer_flush(p_.get()), c_); }

void Producer::sync() { check(l0_producer_sync(p_.get()), c_); }

std::vector<Event> Consumer::poll(std::uint32_t max_bytes) {
    l0_events ev{};
    check(l0_consumer_poll(r_.get(), max_bytes, &ev), c_);
    return take(ev);
}

void Consumer::commit() { check(l0_consumer_commit(r_.get()), c_); }

std::vector<Event> Tail::next(std::chrono::milliseconds wait) {
    l0_events ev{};
    l0_status st = l0_tail_next(t_.get(), static_cast<int>(wait.count()), &ev);
    if (st) l0_events_free(&ev); // (a push that held none for the caller left its memory)
    if (st == L0_TIMEOUT) return {};
    check(st, c_);
    return take(ev);
}

namespace {
std::vector<const char *> c_strs(const std::vector<std::string> &v) {
    std::vector<const char *> out;
    for (const auto &s : v) out.push_back(s.c_str());
    return out;
}
} // namespace

std::pair<std::vector<Event>, std::optional<Changed>> Follow::next(std::chrono::milliseconds wait) {
    l0_events ev{};
    l0_changed ch{};
    int got = 0;
    l0_status st = l0_follow_next(f_.get(), static_cast<int>(wait.count()), &ev, &ch, &got);
    if (st) l0_events_free(&ev); // (a push that held none for the caller left its memory)
    if (st == L0_TIMEOUT) return {};
    check(st, c_);
    if (!got) return {take(ev), std::nullopt};
    Changed out;
    out.added.assign(ch.added, ch.added + ch.n_added);
    out.removed.assign(ch.removed, ch.removed + ch.n_removed);
    for (std::size_t i = 0; i < ch.n_refused; i++) out.refused.emplace_back(ch.refused[i], ch.why[i]);
    l0_changed_free(&ch);
    l0_events_free(&ev);
    return {{}, std::move(out)};
}

void Follow::change(const std::vector<std::string> &add, const std::vector<std::string> &remove) {
    auto a = c_strs(add), r = c_strs(remove);
    check(l0_follow_change(f_.get(), a.data(), a.size(), r.data(), r.size()), c_);
}

std::vector<std::string> Follow::members() const {
    char **names;
    std::size_t n;
    check(l0_follow_members(f_.get(), &names, &n), c_);
    std::vector<std::string> out(names, names + n);
    l0_strings_free(names, n);
    return out;
}

Follow Client::follow(const std::vector<std::string> &streams) {
    auto s = c_strs(streams);
    l0_follow *f;
    check(l0_follow_open(c_.get(), s.data(), s.size(), &f), c_.get());
    return Follow(c_.get(), f);
}

Client::Client(const std::vector<std::string> &nodes, const std::string &token, const Options &opts) {
    std::vector<const char *> addrs;
    for (const auto &n : nodes) addrs.push_back(n.c_str());
    l0_options o{static_cast<std::uint32_t>(opts.rpc_timeout.count()),
                 static_cast<std::uint32_t>(opts.append_deadline.count()),
                 opts.ca_file.empty() ? nullptr : opts.ca_file.c_str(),
                 opts.server_name.empty() ? nullptr : opts.server_name.c_str()};
    l0_client *c = nullptr;
    l0_status st = l0_connect(addrs.data(), addrs.size(), token.c_str(), &o, &c);
    if (st == L0_INVALID) throw Error(Status::Invalid, "leader0: bad nodes (want tcp://host:port or tls://host:port)");
    check(st, nullptr);
    c_.reset(c);
}

Producer Client::producer(const std::string &stream, const std::string &writer) {
    l0_producer *p;
    check(l0_producer_new(c_.get(), stream.c_str(), writer.c_str(), &p), c_.get());
    return Producer(c_.get(), p);
}

Producer Client::producer_at(const std::string &stream, const std::string &writer, std::uint64_t epoch,
                             std::uint64_t next_seq) {
    l0_producer *p;
    check(l0_producer_at(c_.get(), stream.c_str(), writer.c_str(), epoch, next_seq, &p), c_.get());
    return Producer(c_.get(), p);
}

void Client::append(const std::string &stream, const std::string &writer, std::uint64_t epoch, std::uint64_t first_seq,
                    const std::vector<EventIn> &events, Codec codec, std::uint8_t copies) {
    auto in = events_in(events);
    check(l0_append(c_.get(), stream.c_str(), writer.c_str(), epoch, first_seq, in.data(), in.size(),
                    static_cast<l0_codec>(codec), copies),
          c_.get());
}

void Client::append_many(std::vector<BatchIn> &batches, Codec codec, std::uint8_t copies) {
    std::vector<std::vector<l0_event_in>> ins;
    std::vector<l0_batch_in> raw;
    ins.reserve(batches.size());
    for (auto &b : batches) {
        ins.push_back(events_in(b.events));
        raw.push_back({b.stream.c_str(), b.writer.c_str(), b.epoch, b.first_seq, ins.back().data(), ins.back().size(),
                       L0_OK});
    }
    l0_append_many(c_.get(), raw.data(), raw.size(), static_cast<l0_codec>(codec), copies);
    for (std::size_t i = 0; i < batches.size(); i++) batches[i].status = static_cast<Status>(raw[i].status);
}

Consumer Client::consumer(const std::string &stream, const std::string &group, Start start, std::uint64_t time_ms) {
    l0_consumer *r;
    check(l0_consumer_open(c_.get(), stream.c_str(), group.empty() ? nullptr : group.c_str(),
                           static_cast<l0_start>(start), time_ms, &r),
          c_.get());
    return Consumer(c_.get(), r);
}

Consumer Client::consumer_at(const std::string &stream, const Cursor &cursor) {
    l0_consumer *r;
    check(l0_consumer_at(c_.get(), stream.c_str(), cursor.raw(), &r), c_.get());
    return Consumer(c_.get(), r);
}

Tail Client::tail(const std::string &stream, const Cursor &from) {
    l0_tail *t;
    check(l0_tail_open(c_.get(), stream.c_str(), from.raw(), &t), c_.get());
    return Tail(c_.get(), t);
}

std::optional<Cursor> Client::position(const std::string &stream, const std::string &group) {
    l0_cursor *c;
    l0_status st = l0_position(c_.get(), stream.c_str(), group.c_str(), &c);
    if (st == L0_NOT_FOUND) return std::nullopt;
    check(st, c_.get());
    Cursor out(c);
    l0_cursor_free(c);
    return out;
}

void Client::rewind(const std::string &stream, const std::string &group, const Cursor &to) {
    check(l0_rewind(c_.get(), stream.c_str(), group.c_str(), to.raw()), c_.get());
}

std::vector<std::pair<std::string, std::string>> Client::latest(const std::string &stream) {
    l0_entries e{};
    check(l0_latest(c_.get(), stream.c_str(), &e), c_.get());
    std::vector<std::pair<std::string, std::string>> out;
    out.reserve(e.n);
    for (std::size_t i = 0; i < e.n; i++)
        out.emplace_back(std::string(reinterpret_cast<const char *>(e.e[i].key), e.e[i].key_len),
                         std::string(reinterpret_cast<const char *>(e.e[i].value), e.e[i].value_len));
    l0_entries_free(&e);
    return out;
}

std::vector<std::string> Client::streams(const std::string &prefix) {
    char **names;
    std::size_t n;
    check(l0_streams(c_.get(), prefix.c_str(), &names, &n), c_.get());
    std::vector<std::string> out(names, names + n);
    l0_strings_free(names, n);
    return out;
}

std::uint64_t Client::delete_stream(const std::string &stream) {
    std::uint64_t below;
    check(l0_delete(c_.get(), stream.c_str(), &below), c_.get());
    return below;
}

std::uint64_t Client::deleted_below(const std::string &stream) {
    std::uint64_t below;
    check(l0_deleted_below(c_.get(), stream.c_str(), &below), c_.get());
    return below;
}

void Owner::check(l0_status st) const {
    if (st == L0_OK) return;
    std::uint64_t at = 0;
    std::string code = l0_owner_refusal(c_, &at);
    if (st == L0_NOMEM) throw std::bad_alloc();
    throw Error(static_cast<Status>(st), *l0_errmsg(c_) ? l0_errmsg(c_) : l0_status_name(st), code, at);
}

std::optional<std::uint64_t> Owner::checkpoint_seq() const noexcept {
    std::uint64_t seq;
    if (!l0_owner_checkpoint_seq(o_.get(), &seq)) return std::nullopt;
    return seq;
}

std::uint64_t Owner::append(const std::vector<EventIn> &events) {
    auto in = events_in(events);
    std::uint64_t first = 0;
    check(l0_owner_append(o_.get(), in.data(), in.size(), &first));
    return first;
}

std::uint64_t Owner::checkpoint(std::uint64_t time_us, const std::string &state) {
    std::uint64_t seq = 0;
    check(l0_owner_checkpoint(o_.get(), time_us, state.c_str(), &seq));
    return seq;
}

std::uint64_t Owner::handoff(std::uint64_t time_us, const std::string &to, const std::string &note) {
    std::uint64_t seq = 0;
    check(l0_owner_handoff(o_.get(), time_us, to.c_str(), note.c_str(), &seq));
    return seq;
}

std::vector<Event> Owner::read(std::uint64_t from, std::uint32_t max_bytes) {
    l0_events ev{};
    check(l0_owner_read(o_.get(), from, max_bytes, &ev));
    return take(ev);
}

void Owner::told() { check(l0_owner_told(o_.get())); }

std::optional<std::pair<std::uint64_t, std::string>> Owner::read_checkpoint() {
    std::uint64_t seq;
    char *state;
    l0_status st = l0_owner_read_checkpoint(o_.get(), &seq, &state);
    if (st == L0_NOT_FOUND) return std::nullopt;
    check(st);
    std::pair<std::uint64_t, std::string> out(seq, state);
    std::free(state);
    return out;
}

Owner Client::own(const std::string &stream) {
    l0_owner *o = nullptr;
    l0_status st = l0_own(c_.get(), stream.c_str(), &o);
    Owner(c_.get(), nullptr).check(st);
    return Owner(c_.get(), o);
}

Owner Client::takeover(const std::string &stream, std::uint64_t epoch) {
    l0_owner *o = nullptr;
    l0_status st = l0_takeover(c_.get(), stream.c_str(), epoch, &o);
    Owner(c_.get(), nullptr).check(st);
    return Owner(c_.get(), o);
}

std::string dedup_key(std::string_view id) {
    uint8_t out[1024];
    std::size_t n = l0_dedup_key(bytes(id), id.size(), out);
    return std::string(reinterpret_cast<const char *>(out), n);
}

} // namespace leader0
