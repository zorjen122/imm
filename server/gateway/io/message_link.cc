#include "io/message_link.hh"
#include "io/driver.hh"
#include "Logger.h"
#include <grpc/impl/channel_arg_names.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <cassert>

namespace imm::gateway_io
{
message_link::message_link(driver& owner, options config, message_node_id node_id, io::endpoint address)
    : _driver(owner), _options(std::move(config)), _node_id(std::move(node_id)), _address(std::move(address)),
      _engine(io::make_grpc_engine())
{
    namespace ee = grpc_event_engine::experimental;
    grpc::ChannelArguments arguments;
    arguments.SetInt(GRPC_ARG_ENABLE_HTTP_PROXY, 0);
    arguments.SetInt(GRPC_ARG_SERVICE_CONFIG_DISABLE_RESOLUTION, 1);
    arguments.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
    arguments.SetPointerWithVtable(GRPC_ARG_EVENT_ENGINE, &_engine, ee::grpc_event_engine_arg_vtable());
    _channel = grpc::CreateCustomChannel("dns:///" + _address.host + ":" + std::to_string(_address.port),
                                         _options.message_credentials, arguments);
    _stub = gateway::GatewayMessageTransport::NewStub(_channel);
}
message_link::~message_link() { assert(_finished && !_engine); }
void message_link::check_owner() const { assert(seastar::engine_is_ready() && seastar::this_shard_id() == _owner); }
void message_link::start()
{
    check_owner();
    LOG_DEBUG(logger,
              "[gateway/stream] Opening Message stream and sending registration message={} address={}:{} shard={}",
              _node_id, _address.host, _address.port, _owner);
    _stub->async()->Connect(_context.get(), this);
    AddHold();
    StartRead(&_read);
    gateway::GatewayToMessageFrame frame;
    auto* registration = frame.mutable_register_gateway();
    registration->set_protocol_version(1);
    registration->set_gateway_id(_options.gateway_id);
    registration->set_instance_id(_options.instance_id);
    registration->set_shard_id(_owner);
    registration->set_stream_epoch(std::chrono::steady_clock::now().time_since_epoch().count());
    registration->set_capacity(_options.max_writes);
    // 注册帧在 StartCall 之前排入，与命令/心跳共用该 shard 的发送预算。
    try {
        enqueue(std::move(frame));
    } catch (...) {
        stop();
    }
    StartCall();
}
void message_link::enqueue(gateway::GatewayToMessageFrame frame)
{
    check_owner();
    if (_stopping) {
        throw io::stopped();
    }
    auto units = _driver.writes.acquire(frame.ByteSizeLong());
    auto lifetime = _writers.hold();
    // 同一条 gRPC 流一次只能有一笔写操作。按入队顺序先预约写槽，再把任务交给 I/O 调度组，
    // 因为 write(...) 过程中，co_await done 会先挂起以处理其他任务，
    // 所以我们保证的是写任务不会因它被挂起，而被后面的任务 StartWrite(&frame) 。
    auto slot = seastar::get_units(_write_slot, 1);
    (void)seastar::with_scheduling_group(
        _io_group,
        [this, frame = std::move(frame), units = std::move(units), slot = std::move(slot)]() mutable {
            return write(std::move(frame), std::move(units), std::move(slot));
        })
        .handle_exception([this](std::exception_ptr error) {
            if (!_stopping) {
                LOG_WARN(logger, "[gateway/stream] write failed: {}", error);
                stop();
            }
        })
        .finally([lifetime = std::move(lifetime)] {});
}
seastar::future<> message_link::write(gateway::GatewayToMessageFrame frame, capacity_units units,
                                      seastar::future<seastar::semaphore_units<>> slot)
{
    // 当上个 write 任务结束时，exclusive 被析构，于是当前挂起的 co_await 被恢复。
    auto exclusive = co_await std::move(slot);
    if (_stopping) {
        co_return;
    }
    assert(seastar::current_scheduling_group() == _io_group && !_write_done);
    seastar::promise<bool> complete;
    auto done = complete.get_future();
    _write_done = &complete;
    StartWrite(&frame);
    // 停止时可以直接唤醒还在等写槽的任务。StartWrite 已经借用的帧要等 OnWriteDone，
    // 即使写入失败，也要等 gRPC 归还帧之后才能释放内存。
    if (!co_await std::move(done)) {
        stop();
    }
}
void message_link::stop()
{
    check_owner();
    if (_stopping) {
        return;
    }
    _stopping = true;
    _healthy = false;
    _write_slot.broken(io::stopped());
    _context->TryCancel();
    RemoveHold();
}
void message_link::OnReadDone(bool ok)
{
    check_owner();
    if (!ok) {
        stop();
        return;
    }
    if (_read.has_register_result()) {
        _healthy = _read.register_result().accepted();
        if (!_healthy) {
            LOG_WARN(logger,
                     "[gateway/stream] Message rejected registration; closing stream message={} shard={} reason={}",
                     _node_id, _owner, _read.register_result().reason());
            stop();
            return;
        }
        LOG_INFO(logger,
                 "[gateway/stream] Message accepted registration; stream is ready message={} address={}:{} "
                 "shard={}",
                 _node_id, _address.host, _address.port, _owner);
    }
    if (_read.has_drain_notice()) {
        LOG_INFO(logger, "[gateway/stream] Closing stream after Message drain notice message={} shard={}", _node_id,
                 _owner);
        stop();
        return;
    }
    try {
        _driver.on_grpc_frame(*this, std::move(_read));
    } catch (const std::exception& error) {
        LOG_WARN(logger, "[gateway/stream] callback failed: {}", error.what());
        stop();
        return;
    }
    if (!_stopping) {
        StartRead(&_read);
    }
}
void message_link::OnWriteDone(bool ok)
{
    check_owner();
    assert(_write_done);
    auto* complete = std::exchange(_write_done, nullptr);
    if (!ok) {
        stop();
    }
    complete->set_value(ok);
}
void message_link::OnDone(const grpc::Status& status)
{
    check_owner();
    if (_inflight || (!status.ok() && status.error_code() != grpc::StatusCode::CANCELLED)) {
        LOG_WARN(logger,
                 "[gateway/stream] Message stream ended message={} address={}:{} shard={} grpc_status={} "
                 "in_flight_failed={} detail={}",
                 _node_id, _address.host, _address.port, _owner, static_cast<int>(status.error_code()), _inflight,
                 status.error_message());
    } else {
        LOG_DEBUG(logger, "[gateway/stream] Message stream closed message={} shard={} grpc_status={}", _node_id, _owner,
                  static_cast<int>(status.error_code()));
    }
    _healthy = false;
    _finished = true;
    _driver.on_grpc_done(*this);
    _done.set_value();
}
seastar::future<> message_link::close()
{
    auto done = _done.get_future();
    stop();
    co_await std::move(done);
    // OnDone 表示 gRPC 已结束所有流回调。写任务可能还排在调度队列中，
    // 所以继续等待它们退出并归还写槽和发送额度，再释放流的资源。
    co_await _writers.close();
    // 先释放 ClientContext 对本次 RPC 的引用。只释放 Channel 指针时，
    // RPC 仍可能持有底层传输和定时器。
    _context.reset();
    _stub.reset();
    _channel.reset();
    co_await io::close_grpc_engine(_engine);
    _engine.reset();
}
} // namespace imm::gateway_io
