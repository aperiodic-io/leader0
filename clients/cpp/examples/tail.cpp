// Appends a few events and follows the stream: each event as it is appended, and on to the next.
//   tail_example <token> <stream> tcp://host:port...
#include <leader0.hpp>

#include <iostream>

int main(int argc, char **argv) {
    if (argc < 4) {
        std::cerr << "usage: " << argv[0] << " <token> <stream> tcp://host:port...\n";
        return 2;
    }
    try {
        leader0::Client c(std::vector<std::string>(argv + 3, argv + argc), argv[1]);
        auto tail = c.tail(argv[2]);
        auto p = c.producer(argv[2], "tail-example");
        for (int i = 0; i < 3; i++) p.send(static_cast<std::uint64_t>(i), "tick-" + std::to_string(i), "hello " + std::to_string(i));
        p.flush();
        p.sync();
        for (int seen = 0; seen < 3;)
            for (const auto &e : tail.next(std::chrono::seconds(5))) {
                std::cout << e.writer << "/" << e.seq << " " << e.payload << "\n";
                seen++;
            }
    } catch (const leader0::Error &e) {
        std::cerr << e.what() << "\n";
        return 1;
    }
}
