// leader0.hpp: a C++17 client for Leader0's native protocol (libleader0-client++).
//
// RAII types over libleader0-client, the C client (clients/c): one implementation of the wire protocol,
// with its conformance tests and fuzz targets, under both. Each type owns its C handle and frees
// it; Client, Producer, Consumer and Tail move and do not copy, a Cursor copies. Every failure
// throws leader0::Error, whose code() is the C status: Status::Refused is the Go SDK's
// ErrRefused and the Rust SDK's append_refused(), Status::OutcomeUnknown ErrOutcomeUnknown /
// outcome_unknown(), Status::OldProtocol ErrOldProtocol.
//
// A Client is not safe for concurrent use: give each thread its own.
#ifndef LEADER0_HPP
#define LEADER0_HPP

#include <leader0.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace leader0 {

enum class Status : int {
    Ok = L0_OK,
    Invalid = L0_INVALID,
    NoMem = L0_NOMEM,
    Io = L0_IO,
    Timeout = L0_TIMEOUT,
    Protocol = L0_PROTOCOL,
    Remote = L0_REMOTE,
    OldProtocol = L0_OLD_PROTOCOL,
    Refused = L0_REFUSED,
    OutcomeUnknown = L0_OUTCOME_UNKNOWN,
    Unsupported = L0_UNSUPPORTED,
    Closed = L0_CLOSED,
    NotFound = L0_NOT_FOUND,
};

// A failed call: its status and why.
class Error : public std::runtime_error {
  public:
    Error(Status code, const std::string &why, std::string refusal = {}, std::uint64_t at = 0)
        : std::runtime_error(why), code_(code), refusal_(std::move(refusal)), at_(at) {}
    Status code() const noexcept { return code_; }
    // an owner's refusal: "fenced" (an owner of at() took over), "deleted" (below at()),
    // "malformed", "reclaim", "seq_mismatch" (the next number is at()); empty for any other
    const std::string &refusal() const noexcept { return refusal_; }
    std::uint64_t at() const noexcept { return at_; }
    // none of the batch is stored (a conflict of its identity, or rejected)
    bool refused() const noexcept { return code_ == Status::Refused; }
    // it may be stored, or not
    bool outcome_unknown() const noexcept { return code_ == Status::OutcomeUnknown; }

  private:
    Status code_;
    std::string refusal_;
    std::uint64_t at_;
};

enum class Codec { None = L0_CODEC_NONE, Zstd = L0_CODEC_ZSTD };

struct Options {
    std::chrono::milliseconds rpc_timeout{0};     // 0: 1.5 s
    std::chrono::milliseconds append_deadline{0}; // 0: 30 s
    std::string ca_file;                          // tls:// nodes: their CA (empty: the system's)
    std::string server_name;                      // tls:// nodes: the name checked (empty: the host)
};

// An event to append: its time (us), its key (a dedup id as dedup_key makes it, or a compacted
// stream's key) and its payload, viewed: they must outlive the call.
struct EventIn {
    std::uint64_t time_us = 0;
    std::string_view key;
    std::string_view payload;
};

// An event read.
struct Event {
    std::string stream, writer;
    std::uint64_t epoch = 0, seq = 0, time_us = 0;
    std::string key, payload;
};

// A position in a stream: per writer log (writer, epoch), the next sequence to read.
class Cursor {
  public:
    struct Entry {
        std::string writer;
        std::uint64_t epoch, seq;
    };
    Cursor();
    Cursor(const Cursor &o);
    Cursor(Cursor &&o) noexcept = default;
    Cursor &operator=(Cursor o) noexcept {
        std::swap(c_, o.c_);
        return *this;
    }
    explicit Cursor(const l0_cursor *c);
    std::size_t size() const noexcept { return l0_cursor_len(c_.get()); }
    std::vector<Entry> entries() const;
    std::optional<std::uint64_t> get(const std::string &writer, std::uint64_t epoch) const;
    void set(const std::string &writer, std::uint64_t epoch, std::uint64_t seq);
    const l0_cursor *raw() const noexcept { return c_.get(); }

  private:
    struct Free {
        void operator()(l0_cursor *c) const noexcept { l0_cursor_free(c); }
    };
    std::unique_ptr<l0_cursor, Free> c_;
};

enum class Start {
    Beginning = L0_START_BEGINNING,
    End = L0_START_END,
    Time = L0_START_TIME,
    CommittedOrBeginning = L0_START_COMMITTED_OR_BEGINNING,
    CommittedOrEnd = L0_START_COMMITTED_OR_END,
};

class Client;

// One writer log of a stream at a new epoch, numbering its events (l0_producer).
class Producer {
  public:
    // buffers an event with its dedup id (empty: never deduplicated)
    void send(std::uint64_t time_us, std::string_view id, std::string_view payload);
    // buffers an event of a compacted stream under its key
    void put(std::uint64_t time_us, std::string_view key, std::string_view payload);
    bool full() const noexcept { return l0_producer_full(p_.get()) != 0; }
    // sends what is buffered as one batch, without waiting for its ack (up to 128 wait at once)
    void flush();
    // flushes what is buffered, then waits for every batch flushed to be acknowledged: durable
    // once it returns; an outcome unknown at the oldest's deadline throws, the batch kept and
    // sent again by the next
    void sync();
    std::size_t in_flight() const noexcept { return l0_producer_in_flight(p_.get()); }
    void set_codec(Codec c) noexcept { l0_producer_set_codec(p_.get(), static_cast<l0_codec>(c)); }
    std::uint64_t epoch() const noexcept { return l0_producer_epoch(p_.get()); }
    std::uint64_t next_seq() const noexcept { return l0_producer_next_seq(p_.get()); }

  private:
    friend class Client;
    struct Free {
        void operator()(l0_producer *p) const noexcept { l0_producer_free(p); }
    };
    Producer(l0_client *c, l0_producer *p) : c_(c), p_(p) {}
    l0_client *c_;
    std::unique_ptr<l0_producer, Free> p_;
};

// A reader of a stream from a cursor (l0_consumer).
class Consumer {
  public:
    // the events past the cursor, about max_bytes of batches at most; none: caught up
    std::vector<Event> poll(std::uint32_t max_bytes = 1u << 20);
    Cursor cursor() const { return Cursor(l0_consumer_cursor(r_.get())); }
    void commit();

  private:
    friend class Client;
    struct Free {
        void operator()(l0_consumer *r) const noexcept { l0_consumer_free(r); }
    };
    Consumer(l0_client *c, l0_consumer *r) : c_(c), r_(r) {}
    l0_client *c_;
    std::unique_ptr<l0_consumer, Free> r_;
};

// A live feed of a stream from a cursor, on a connection of its own (l0_tail).
class Tail {
  public:
    // events past the cursor within `wait` (none: nothing yet, the tail still open); throws when
    // the tail ends: open another from cursor()
    std::vector<Event> next(std::chrono::milliseconds wait);
    Cursor cursor() const { return Cursor(l0_tail_cursor(t_.get())); }

  private:
    friend class Client;
    struct Free {
        void operator()(l0_tail *t) const noexcept { l0_tail_close(t); }
    };
    Tail(l0_client *c, l0_tail *t) : c_(c), t_(t) {}
    l0_client *c_;
    std::unique_ptr<l0_tail, Free> t_;
};

// An owned stream's owner at one epoch (l0_owner): it numbers the stream's events densely, and
// one that takes over fences it (its next append throws Error with refusal() "fenced").
class Owner {
  public:
    std::uint64_t epoch() const noexcept { return l0_owner_epoch(o_.get()); }
    // the number the next event takes: every one below it acknowledged
    std::uint64_t len() const noexcept { return l0_owner_len(o_.get()); }
    std::optional<std::uint64_t> checkpoint_seq() const noexcept;
    // events (time, payload; keys empty) at the next numbers: the first's
    std::uint64_t append(const std::vector<EventIn> &events);
    // a checkpoint of state (JSON): its number
    std::uint64_t checkpoint(std::uint64_t time_us, const std::string &state);
    std::uint64_t handoff(std::uint64_t time_us, const std::string &to, const std::string &note);
    std::vector<Event> read(std::uint64_t from, std::uint32_t max_bytes = 1u << 20);
    void told();
    // the latest checkpoint: its number and state (JSON)
    std::optional<std::pair<std::uint64_t, std::string>> read_checkpoint();

  private:
    friend class Client;
    struct Free {
        void operator()(l0_owner *o) const noexcept { l0_owner_free(o); }
    };
    Owner(l0_client *c, l0_owner *o) : c_(c), o_(o) {}
    void check(l0_status st) const;
    l0_client *c_;
    std::unique_ptr<l0_owner, Free> o_;
};

// A change's answer, one part a node: the streams added, removed, and refused with why.
struct Changed {
    std::vector<std::string> added, removed;
    std::vector<std::pair<std::string, std::string>> refused;
};

// A live feed of a set of streams (l0_follow): a feed of each on its preferred node, merged.
// Live, with no position: one opened again (from members()) starts from now.
class Follow {
  public:
    // the next batch of one stream's events, or a part of a change's answer, within `wait`
    // (neither: both empty); throws when the feed ends: open another from members()
    std::pair<std::vector<Event>, std::optional<Changed>> next(std::chrono::milliseconds wait);
    void change(const std::vector<std::string> &add, const std::vector<std::string> &remove);
    std::vector<std::string> members() const;

  private:
    friend class Client;
    struct Free {
        void operator()(l0_follow *f) const noexcept { l0_follow_close(f); }
    };
    Follow(l0_client *c, l0_follow *f) : c_(c), f_(f) {}
    l0_client *c_;
    std::unique_ptr<l0_follow, Free> f_;
};

// A batch of append_many, and its outcome.
struct BatchIn {
    std::string stream, writer;
    std::uint64_t epoch = 0, first_seq = 0;
    std::vector<EventIn> events;
    Status status = Status::Ok;
};

class Client {
  public:
    // nodes: tcp://host:port or tls://host:port each. Dials nothing yet.
    Client(const std::vector<std::string> &nodes, const std::string &token, const Options &opts = {});
    Client(Client &&) noexcept = default;
    Client &operator=(Client &&) noexcept = default;

    std::size_t preferred(const std::string &stream) const { return l0_preferred(c_.get(), stream.c_str()); }
    Producer producer(const std::string &stream, const std::string &writer);
    Producer producer_at(const std::string &stream, const std::string &writer, std::uint64_t epoch,
                         std::uint64_t next_seq);
    // one batch of (stream, writer, epoch) from first_seq: its identity; copies 0: two
    void append(const std::string &stream, const std::string &writer, std::uint64_t epoch, std::uint64_t first_seq,
                const std::vector<EventIn> &events, Codec codec = Codec::None, std::uint8_t copies = 0);
    // several batches, a frame per node: each one's outcome in its status; throws none
    void append_many(std::vector<BatchIn> &batches, Codec codec = Codec::None, std::uint8_t copies = 0);
    // group: empty for none
    Consumer consumer(const std::string &stream, const std::string &group, Start start, std::uint64_t time_ms = 0);
    Consumer consumer_at(const std::string &stream, const Cursor &cursor);
    Tail tail(const std::string &stream, const Cursor &from = Cursor());
    Follow follow(const std::vector<std::string> &streams);
    // read from the nodes this client was given, not the stream's: give it every node
    std::optional<Cursor> position(const std::string &stream, const std::string &group);
    void rewind(const std::string &stream, const std::string &group, const Cursor &to = Cursor());
    // a compacted stream's newest value of every key, by key
    std::vector<std::pair<std::string, std::string>> latest(const std::string &stream);
    std::vector<std::string> streams(const std::string &prefix = "");
    // an owned stream taken over at a new epoch, or at `epoch`
    Owner own(const std::string &stream);
    Owner takeover(const std::string &stream, std::uint64_t epoch);
    // the epoch a new writer of the name needs (at or above)
    std::uint64_t delete_stream(const std::string &stream);
    std::uint64_t deleted_below(const std::string &stream);

  private:
    struct Free {
        void operator()(l0_client *c) const noexcept { l0_close(c); }
    };
    std::unique_ptr<l0_client, Free> c_;
};

// A dedup id as it travels: itself up to 1024 bytes, a longer one its 16-byte xxh3-128.
std::string dedup_key(std::string_view id);

} // namespace leader0

#endif
