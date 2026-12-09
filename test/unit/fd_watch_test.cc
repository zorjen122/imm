#include "reactor/fd_watch.hh"
#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <sys/socket.h>
#include <unistd.h>
#include <stdexcept>

namespace
{
void require(bool condition, const char* message)
{
    if (!condition) {
        throw std::runtime_error(message);
    }
}

seastar::future<int> run()
{
    for (unsigned round = 0; round < 128; ++round) {
        int descriptors[2];
        require(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, descriptors) == 0,
                "socketpair failed");
        auto source = seastar::file_desc::from_fd(descriptors[0]);
        auto peer = seastar::file_desc::from_fd(descriptors[1]);
        seastar::promise<> notified;
        auto ready = notified.get_future();
        std::shared_ptr<imm::io::fd_watch> watch;
        watch = imm::io::fd_watch::create(
            source.get(),
            [&] {
                watch->set(0, false);
                notified.set_value();
            },
            [] {});
        watch->set(0, true);
        require(write(peer.get(), "x", 1) == 1, "socket write failed");
        co_await std::move(ready);
        co_await watch->stop();
        char value{};
        require(read(source.get(), &value, 1) == 1 && value == 'x', "pending socket data lost");
        require(read(source.get(), &value, 1) == 0, "stop did not shut down the original socket");

        int pending_descriptors[2];
        require(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pending_descriptors) == 0,
                "pending socketpair failed");
        auto pending_source = seastar::file_desc::from_fd(pending_descriptors[0]);
        auto pending_peer = seastar::file_desc::from_fd(pending_descriptors[1]);
        auto waiting = imm::io::fd_watch::create(pending_source.get(), [] {}, [] {});
        waiting->set(0, true);
        co_await seastar::sleep(std::chrono::milliseconds(1));
        co_await waiting->stop();
        require(read(pending_source.get(), &value, 1) == 0, "pending watch did not shut down the original socket");

        auto udp = seastar::file_desc::from_fd(socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
        auto dns_watch = imm::io::fd_watch::create(udp.get(), [] {}, [] {});
        dns_watch->set(0, true);
        co_await seastar::sleep(std::chrono::milliseconds(1));
        co_await dns_watch->stop();
    }
    co_return 0;
}
} // namespace

int main(int argc, char** argv)
{
    seastar::app_template app;
    return app.run(argc, argv, run);
}
