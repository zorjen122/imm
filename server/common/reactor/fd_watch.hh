#pragma once
#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/when_all.hh>
#include <fcntl.h>
#include <functional>
#include <memory>
#include <system_error>
#include <vector>

namespace imm::io
{
// 协议库拥有 socket 并执行读写。这里复制一份文件描述符，让 reactor 等待可读或可写通知。
// 两个描述符指向同一个 socket，因此 stop() 中的 shutdown 也会影响协议库。
// 只有在连接确定要关闭时才调用 stop()。
class fd_watch : public std::enable_shared_from_this<fd_watch>
{
    seastar::pollable_fd _fd;
    seastar::condition_variable _changed[2];
    bool _enabled[2]{};
    bool _closing{};
    std::function<void()> _callbacks[2];
    std::vector<seastar::future<>> _tasks;
    static seastar::pollable_fd duplicate(int fd)
    {
        const int copy = fcntl(fd, F_DUPFD_CLOEXEC, 0);
        if (copy < 0) {
            throw std::system_error(errno, std::system_category(), "duplicate readiness socket");
        }
        return seastar::pollable_fd(seastar::file_desc::from_fd(copy));
    }
    fd_watch(int fd, std::function<void()> read, std::function<void()> write)
        : _fd(duplicate(fd)), _callbacks{std::move(read), std::move(write)}
    {
    }
    // 读、写监控各有一个协程。它们各自持有对象，等待就绪或执行回调时对象都还活着。
    // 所有者必须调用并等待 stop()，否则等待中的协程可能一直保留它。
    static seastar::future<> run(std::shared_ptr<fd_watch> self, unsigned index)
    {
        while (!self->_closing) {
            co_await self->_changed[index].wait([&] { return self->_closing || self->_enabled[index]; });
            if (self->_closing) {
                break;
            }
            try {
                if (index == 0) {
                    co_await self->_fd.readable();
                } else {
                    co_await self->_fd.writeable();
                }
            } catch (...) {
                if (self->_closing) {
                    break;
                }
                throw;
            }
            if (!self->_closing && self->_enabled[index]) {
                self->_callbacks[index]();
            }
        }
    }

  public:
    static std::shared_ptr<fd_watch> create(int fd, std::function<void()> read, std::function<void()> write)
    {
        auto watch = std::shared_ptr<fd_watch>(new fd_watch(fd, std::move(read), std::move(write)));
        watch->_tasks.push_back(run(watch, 0));
        watch->_tasks.push_back(run(watch, 1));
        return watch;
    }
    void set(unsigned index, bool enabled)
    {
        _enabled[index] = enabled;
        _changed[index].broadcast();
    }
    seastar::future<> stop()
    {
        _closing = true;
        _changed[0].broadcast();
        _changed[1].broadcast();
        // 先用 shutdown 唤醒已提交的就绪等待，等监控协程全部返回后再关闭描述符。
        // 在 io_uring 上，等待完成事件送达之前，reactor 仍可能访问此描述符关联的状态。
        _fd.shutdown(SHUT_RDWR);
        co_await seastar::when_all_succeed(_tasks.begin(), _tasks.end());
        _tasks.clear();
        _fd.close();
    }
};

} // namespace imm::io
