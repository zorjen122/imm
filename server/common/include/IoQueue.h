#pragma once

#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/when_all.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <concepts>
#include <type_traits>
#include <utility>
#include <cassert>
#include <seastar/core/queue.hh>
#include <seastar/core/semaphore.hh>
#include <memory>
#include <stdexcept>
#include <variant>
#include <vector>

namespace imm::io
{

class overloaded : public std::runtime_error
{
  public:
    overloaded() : std::runtime_error("I/O queue full") {}
};
class stopped : public std::runtime_error
{
  public:
    stopped() : std::runtime_error("I/O service stopping") {}
};

struct queue_limits {
    size_t pending{128};
    size_t bytes{1024 * 1024};
    unsigned concurrency{4};
};

// 同一 shard 上，业务协程用 submit() 把操作参数交给队列，并拿到等待结果的 future。
// 每个操作类型对应一个 Backend::execute() 重载。驱动必须让等待 I/O 的操作异步挂起。
// 排队容量不足时立即返回错误。销毁队列前，调用者要停止接收、取消底层 I/O，并等待消费者退出。
template <typename Backend, typename OperationVariant> class operation_queue;

template <typename Backend, typename... Operations> class operation_queue<Backend, std::variant<Operations...>>
{
    template <typename Operation> struct job {
        Operation operation;
        seastar::promise<typename Operation::result_type> completion;
    };
    using entry = std::variant<job<Operations>...>;
    Backend& _backend;
    queue_limits _limits;
    seastar::scheduling_group _group;
    unsigned _owner{seastar::this_shard_id()};
    bool _accepting{};
    struct pending_job {
        seastar::semaphore_units<> bytes;
        std::unique_ptr<entry> item;
    };
    seastar::semaphore _bytes;
    // 只有本 shard 的任务访问队列。队列自带的异步 pop 只接受一个等待者，
    // 因此多个消费者统一等 _ready，醒来后再做立即 pop。
    seastar::queue<pending_job> _pending;
    seastar::condition_variable _ready;
    std::vector<seastar::future<>> _consumers;

    void check_owner() const
    {
        if (seastar::this_shard_id() != _owner) {
            throw std::logic_error("cross-shard I/O submission");
        }
    }
    template <typename Operation> seastar::future<> execute(job<Operation> item)
    {
        try {
            if constexpr (std::is_void_v<typename Operation::result_type>) {
                co_await _backend.execute(std::move(item.operation));
                item.completion.set_value();
            } else {
                item.completion.set_value(co_await _backend.execute(std::move(item.operation)));
            }
        } catch (...) {
            item.completion.set_exception(std::current_exception());
        }
    }
    seastar::future<> consume()
    {
        while (true) {
            // 通知发出后，队列里的任务可能已被别的消费者取走。
            // 醒来后若队列仍空就继续等。确认队列有任务后直接取出，中间没有挂起点。
            while (_pending.empty() && _accepting) {
                co_await _ready.when();
            }
            if (!_accepting) {
                co_return;
            }
            // 出队释放的是排队字节额度。业务参数和结果通知随 job 转给执行协程。
            // 每个消费者要等手里的操作结束才取下一项，所以同时执行的数量由消费者数限制。
            auto pending = _pending.pop();
            pending.bytes.return_all();
            auto item = std::move(pending.item);
            co_await std::visit([this]<typename Operation>(job<Operation>& value) { return execute(std::move(value)); },
                                *item);
        }
    }

  public:
    operation_queue(Backend& backend, queue_limits limits, seastar::scheduling_group group)
        : _backend(backend), _limits(limits), _group(group), _bytes(limits.bytes), _pending(limits.pending)
    {
        if (!limits.pending || !limits.bytes || !limits.concurrency) {
            throw std::invalid_argument("I/O queue limits must be positive");
        }
    }
    ~operation_queue() { assert(_consumers.empty() && _pending.empty()); }
    operation_queue(const operation_queue&) = delete;
    operation_queue& operator=(const operation_queue&) = delete;

    void start()
    {
        check_owner();
        if (_accepting || !_consumers.empty()) {
            throw std::logic_error("I/O queue already started");
        }
        _accepting = true;
        for (unsigned index = 0; index < _limits.concurrency; ++index) {
            _consumers.push_back(seastar::with_scheduling_group(_group, [this] { return consume(); }));
        }
    }
    // 操作参数按值交给队列，调用方随后只需等待 future。如果执行失败，future 会给出对应的异常，
    // 是否重试由调用方决定。消费者在 I/O 调度组执行，等待结果的调用方在原调度组恢复。
    template <typename Operation>
        requires(std::same_as<Operation, Operations> || ...)
    seastar::future<typename Operation::result_type> submit(Operation operation)
    {
        check_owner();
        using result_type = typename Operation::result_type;
        if (!_accepting) {
            return seastar::make_exception_future<result_type>(stopped());
        }
        // entry 的固定存储与操作声明的动态参数大小合计用于额度估算，
        // 不包括分配器开销及驱动执行期间分配的缓冲区。
        const size_t bytes = sizeof(entry) + operation.byte_size();
        auto storage = seastar::try_get_units(_bytes, bytes);
        if (_pending.full() || !storage) {
            return seastar::make_exception_future<result_type>(overloaded());
        }
        auto item = std::make_unique<entry>(std::in_place_type<job<Operation>>, std::move(operation),
                                            seastar::promise<result_type>{});
        auto result = std::get<job<Operation>>(*item).completion.get_future();
        const bool pushed = _pending.push(pending_job{std::move(*storage), std::move(item)});
        assert(pushed);
        _ready.signal();
        return result;
    }
    // 拒绝新请求，并用 stopped 唤醒还在排队的请求。已经开始执行的请求仍由消费者处理。
    // 调用方应在等待 stop() 前取消底层连接或 RPC，让挂起中的消费者也有机会退出。
    void begin_stop()
    {
        check_owner();
        _accepting = false;
        while (!_pending.empty()) {
            auto pending = _pending.pop();
            auto item = std::move(pending.item);
            std::visit([]<typename Operation>(job<Operation>& value) { value.completion.set_exception(stopped()); },
                       *item);
        }
        _ready.broadcast();
    }
    seastar::future<> stop()
    {
        begin_stop();
        co_await seastar::when_all_succeed(_consumers.begin(), _consumers.end());
        _consumers.clear();
    }
};
} // namespace imm::io
