// The C++ types against a real leader0-node (one node: what holds on any cluster; the C client's
// acceptance test covers several nodes, kills and TLS under these). Needs $LEADER0_NODE, else
// ../../target/release/leader0-node from clients/cpp, else skipped (exit 77).
#include <leader0.hpp>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <signal.h>
#include <sstream>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

static int failed;
#define CHECK(c)                                                                                   \
    do {                                                                                           \
        if (!(c)) {                                                                                \
            std::fprintf(stderr, "%s:%d: CHECK(%s) failed\n", __FILE__, __LINE__, #c);             \
            failed = 1;                                                                            \
        }                                                                                          \
    } while (0)

// a JSON file's string value of `key` (the first): enough of cluster.json
static std::string field(const std::string &text, const std::string &key) {
    auto at = text.find("\"" + key + "\"");
    at = text.find('"', text.find(':', at) + 1);
    return text.substr(at + 1, text.find('"', at + 1) - at - 1);
}

int main() {
    const char *env = std::getenv("LEADER0_NODE");
    std::string bin = env ? env : "../../target/release/leader0-node";
    if (access(bin.c_str(), X_OK) != 0) {
        if (env) return 1;
        std::fprintf(stderr, "no leader0-node at %s: skipped\n", bin.c_str());
        return 77;
    }
    char dir[] = "/tmp/leader0-cpp-XXXXXX";
    if (!mkdtemp(dir)) return 1;
    std::string d = dir, port = std::to_string(13500 + getpid() % 400);
    if (std::system(("'" + bin + "' init --nodes 1 --dir " + d + " --base-port " + port + " > " + d + "/init.log 2>&1").c_str()))
        return 1;
    std::stringstream ss;
    ss << std::ifstream(d + "/cluster.json").rdbuf();
    std::string token = field(ss.str(), "token");
    pid_t pid = fork();
    if (pid == 0) {
        std::freopen((d + "/n0.log").c_str(), "w", stdout);
        dup2(fileno(stdout), 2);
        execl(bin.c_str(), bin.c_str(), "serve", "--config", (d + "/node-0.json").c_str(), (char *)nullptr);
        _exit(127);
    }
    std::vector<std::string> nodes{"tcp://127.0.0.1:" + port};
    leader0::Client c(nodes, token);
    // (till it listens)
    for (int i = 0; i < 500; i++) {
        try {
            c.deleted_below("x");
            break;
        } catch (const leader0::Error &) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }
    {
        auto tail = c.tail("cpp.s");
        auto p = c.producer("cpp.s", "w");
        for (int i = 0; i < 10; i++) p.send(static_cast<std::uint64_t>(i), "id-" + std::to_string(i), "e" + std::to_string(i));
        p.flush();
        CHECK(p.next_seq() == 10);
        p.sync();
        CHECK(p.in_flight() == 0);
        std::size_t seen = 0;
        for (int k = 0; k < 50 && seen < 10; k++) seen += tail.next(std::chrono::milliseconds(200)).size();
        CHECK(seen == 10);
        auto r = c.consumer("cpp.s", "g", leader0::Start::CommittedOrBeginning);
        std::string got;
        for (auto ev = r.poll(); !ev.empty(); ev = r.poll())
            for (auto &e : ev) got += e.payload + ",";
        CHECK(got == "e0,e1,e2,e3,e4,e5,e6,e7,e8,e9,");
        r.commit();
        auto pos = c.position("cpp.s", "g");
        CHECK(pos && pos->get("w", p.epoch()) == 10u);
        CHECK(!c.position("cpp.s", "none").has_value());
        c.rewind("cpp.s", "g");
        auto again = c.consumer("cpp.s", "g", leader0::Start::CommittedOrEnd);
        CHECK(again.poll().size() == 10);
        // the same identity, other bytes: refused
        c.append("cpp.s", "r", 5, 0, {{1, "a", "x"}});
        c.append("cpp.s", "r", 5, 0, {{1, "a", "x"}});
        try {
            c.append("cpp.s", "r", 5, 0, {{1, "a", "y"}});
            CHECK(false);
        } catch (const leader0::Error &e) {
            CHECK(e.refused());
        }
        // an owned stream: a takeover fences the owner before it
        auto a = c.own("cpp.owned");
        CHECK(a.append({{1, "", "x"}, {2, "", "y"}}) == 0 && a.len() == 2);
        CHECK(a.checkpoint(3, "{\"at\":2}") == 2);
        auto b = c.own("cpp.owned");
        CHECK(b.len() == 3 && b.checkpoint_seq() == 2u && b.read_checkpoint()->first == 2);
        try {
            a.append({{4, "", "z"}});
            CHECK(false);
        } catch (const leader0::Error &e) {
            CHECK(e.refused() && e.refusal() == "fenced" && e.at() == b.epoch());
        }
        CHECK(b.append({{4, "", "z"}}) == 3);
        b.told();
        CHECK(b.read(0).size() >= 1);
        // a feed of a set of streams: its answer, then an event appended to one of them
        auto fl = c.follow({"cpp.f1", "cpp.f2"});
        std::size_t added = 0;
        for (int k = 0; k < 20 && added < 2; k++)
            if (auto [ev, ch] = fl.next(std::chrono::milliseconds(250)); ch) added += ch->added.size();
        CHECK(added == 2 && fl.members() == (std::vector<std::string>{"cpp.f1", "cpp.f2"}));
        c.append("cpp.f2", "w", 1, 0, {{1, "", "hi"}});
        std::string fed;
        for (int k = 0; k < 20 && fed.empty(); k++)
            for (auto &e : fl.next(std::chrono::milliseconds(250)).first) fed = e.payload;
        CHECK(fed == "hi");
        fl.change({}, {"cpp.f1"});
        CHECK(c.streams("cpp.s") == std::vector<std::string>{"cpp.s"});
        auto below = c.delete_stream("cpp.s");
        CHECK(below > 0 && c.deleted_below("cpp.s") == below);
        leader0::Client bad(nodes, "not-the-token");
        try {
            bad.streams();
            CHECK(false);
        } catch (const leader0::Error &e) {
            CHECK(e.code() == leader0::Status::Io || e.code() == leader0::Status::Remote);
        }
    }
    kill(pid, SIGKILL);
    waitpid(pid, nullptr, 0);
    std::system(("rm -rf " + d).c_str());
    if (failed) return 1;
    std::printf("cpp test_acceptance: ok\n");
    return 0;
}
