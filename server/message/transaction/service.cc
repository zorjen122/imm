#include "transaction/service.hh"
#include "api/protocol.hh"
#include "Logger.h"
#include <seastar/core/with_scheduling_group.hh>

namespace imm::message_transaction
{
service::service(message_io::options config, seastar::scheduling_group transaction, seastar::scheduling_group io_group,
                 message_transport::server& transport)
    : _driver(config), _io(_driver, config.queue, io_group),
      _requests_budget(config.max_requests, config.max_request_bytes), _transaction(transaction), _transport(transport),
      _messages(_io), _friends(_io), _groups(_io), _files(_io)
{
}
seastar::future<> service::start(
    std::function<seastar::future<gateway::ClientForwardStatus>(gateway::SessionLease, gateway::ClientForwardEnvelope)>
        forward)
{
    _forward = std::move(forward);
    co_await _driver.start();
    _io.start();
}
void service::reply(const request_context& context, protocol::Packet response)
{
    gateway::MessageToGatewayFrame frame;
    auto* result = frame.mutable_command_result();
    result->set_request_id(context.command.request_id());
    result->set_error(TcpPacketError(response));
    result->set_retryable(isRetryableError(result->error()));
    result->set_packet(SerializeTcpPacket(response));
    const auto error = result->error();
    const bool queued = _transport.reply(context.origin, std::move(frame));
    if (error != ErrorCodes::Success) {
        LOG_WARN(logger,
                 "[message/command] Command produced an error correlation_id={} operation={} api_error={} "
                 "result_queued={}",
                 context.command.request_id(), protocol::Operation_Name(context.command.operation()), error, queued);
    }
    if (!queued) {
        LOG_WARN(logger,
                 "[message/command] Could not queue command result on origin stream correlation_id={} gateway={}",
                 context.command.request_id(), context.origin.gateway_id);
    }
}
void service::submit(message_transport::stream_route origin, gateway::CommandEnvelope command)
{
    request_context context{std::move(origin), std::move(command), {}, {}};
    try {
        if (_stopping) {
            throw io::stopped();
        }
        request_permit permit{_requests.hold(),
                              _requests_budget.acquire(sizeof(request_context) + context.command.ByteSizeLong() +
                                                       context.command.packet().size())};
        const int error = message_protocol::decode(context);
        if (error != ErrorCodes::Success) {
            reply(context, MakeErrorPacket(error));
            return;
        }
        const auto* route = message_protocol::route_for(context.command.operation());
        (void)seastar::with_scheduling_group(_transaction, [this, context = std::move(context),
                                                            permit = std::move(permit), route]() mutable {
            return process(std::move(context), std::move(permit), route);
        }).handle_exception([](std::exception_ptr error) {
            LOG_ERROR(logger, "[message/transaction] unhandled completion: {}", error);
        });
    } catch (const io::overloaded&) {
        LOG_WARN(logger, "[message/command] Rejected command because request budget is exhausted correlation_id={}",
                 context.command.request_id());
        reply(context, MakeErrorPacket(ErrorCodes::ResourceExhausted));
    } catch (const io::stopped&) {
        reply(context, MakeErrorPacket(ErrorCodes::DependencyUnavailable));
    }
}
seastar::future<> service::process(request_context context, request_permit permit, const message_protocol::route* route)
{
    protocol::Packet response;
    try {
        LOG_DEBUG(logger,
                  "[message/command] Validating command session lease correlation_id={} operation={} "
                  "origin_gateway={} shard={}",
                  context.command.request_id(), protocol::Operation_Name(context.command.operation()),
                  context.origin.gateway_id, seastar::this_shard_id());
        // Gateway 曾经验证过登录，但设备可能在命令排队期间重连。
        // 用 Redis 中的当前在线记录核对这条命令所属的连接，避免旧连接继续执行业务。
        message_io::get_session lookup{context.command.actor_uid(), context.command.actor_device_id()};
        const auto lease = co_await _io.submit(std::move(lookup));
        if (lease.gateway_id() != context.origin.gateway_id || lease.instance_id() != context.origin.instance_id ||
            lease.shard_id() != context.origin.shard_id || lease.connection_id() != context.command.connection_id() ||
            lease.generation() != context.command.connection_generation()) {
            LOG_WARN(logger,
                     "[message/command] Session lease does not match origin; rejecting command "
                     "correlation_id={} origin_gateway={} expected_generation={} current_generation={}",
                     context.command.request_id(), context.origin.gateway_id, context.command.connection_generation(),
                     lease.generation());
            response = MakeErrorPacket(ErrorCodes::AuthenticationRequired);
        } else {
            LOG_DEBUG(logger,
                      "[message/command] Session lease accepted; running operation correlation_id={} operation={}",
                      context.command.request_id(), protocol::Operation_Name(context.command.operation()));
            auto pending = (this->*route->handle)(context);
            response = co_await std::move(pending);
        }
    } catch (const io::overloaded&) {
        response = MakeErrorPacket(ErrorCodes::ResourceExhausted);
    } catch (const io::stopped&) {
        response = MakeErrorPacket(ErrorCodes::DependencyUnavailable);
    } catch (const std::exception& error) {
        LOG_WARN(logger, "[message/transaction] dependency failed request={} error={}", context.command.request_id(),
                 error.what());
        response = MakeErrorPacket(ErrorCodes::DependencyUnavailable);
    }
    const bool success = TcpPacketError(response) == ErrorCodes::Success;
    // 先尝试把业务结果放回来源 Gateway 的流，让发送方可以尽早收到回复。
    // 业务成功时继续尝试在线推送，即使回复因来源流关闭而没有入队。
    reply(context, std::move(response));
    if (success) {
        try {
            co_await deliver(context);
        } catch (const std::exception& error) {
            // 在线推送抛异常后，本次推送结束，已经生成的命令结果保持有效。
            // 如果推送的是已落库的聊天消息，接收方仍可以通过历史同步取回内容。
            LOG_WARN(logger, "[message/delivery] request={} error={}", context.command.request_id(), error.what());
        }
    }
}
seastar::future<> service::deliver(request_context& context)
{
    size_t index{};
    for (const delivery& delivery : context.deliveries) {
        message_io::get_sessions lookup{delivery.recipient_uid};
        LOG_DEBUG(logger, "[message/delivery] Looking up online sessions correlation_id={} recipient_uid={}",
                  context.command.request_id(), delivery.recipient_uid);
        auto leases = co_await _io.submit(lookup);
        if (leases.empty()) {
            LOG_DEBUG(logger,
                      "[message/delivery] No online session found; skipping push correlation_id={} recipient_uid={}",
                      context.command.request_id(), delivery.recipient_uid);
        }
        auto envelope =
            message_protocol::make_forward(delivery, context.command.request_id() + ":" + std::to_string(index++));
        for (const gateway::SessionLease& lease : leases) {
            if (lease.device_id() == delivery.excluded_device_id) {
                continue;
            }
            // 设备可能在读取在线列表后换了一条连接。若再次查到的在线记录已变，就跳过该设备。
            // 若记录仍相同，将当时的连接 ID 和代数交给 Gateway，由它在入队之前再核对一次。
            message_io::get_session current_lookup{delivery.recipient_uid, lease.device_id()};
            const auto current = co_await _io.submit(std::move(current_lookup));
            if (current.SerializeAsString() != lease.SerializeAsString()) {
                LOG_DEBUG(logger,
                          "[message/delivery] Skipped session because route changed during lookup correlation_id={} "
                          "recipient_uid={} previous_generation={} current_generation={}",
                          context.command.request_id(), delivery.recipient_uid, lease.generation(),
                          current.generation());
                continue;
            }
            auto target = envelope;
            target.set_forward_id(envelope.forward_id() + ":" + lease.device_id());
            target.set_recipient_device_id(lease.device_id());
            target.set_expected_connection_id(lease.connection_id());
            target.set_expected_connection_generation(lease.generation());
            const auto forward_id = target.forward_id();
            const auto status = co_await _forward(lease, std::move(target));
            if (status == gateway::CLIENT_FORWARD_STATUS_QUEUED) {
                LOG_DEBUG(logger,
                          "[message/delivery] Queued push on Message stream forward_id={} message_id={} gateway={}",
                          forward_id, envelope.message_id(), lease.gateway_id());
            } else {
                LOG_WARN(logger,
                         "[message/delivery] Could not queue push on Message stream forward_id={} message_id={} "
                         "gateway={} status={}",
                         forward_id, envelope.message_id(), lease.gateway_id(),
                         gateway::ClientForwardStatus_Name(status));
            }
        }
    }
}
protocol::Packet service::stage_message(request_context& context, accepted_message accepted)
{
    if (accepted.should_forward) {
        LOG_DEBUG(logger,
                  "[message/delivery] Message persisted; preparing online push correlation_id={} message_id={} "
                  "recipients={}",
                  context.command.request_id(), TcpPacketReliableSequence(accepted.forward_packet),
                  accepted.recipients.size());
        for (const int64_t recipient : accepted.recipients) {
            context.deliveries.push_back({recipient, accepted.forward_packet, {}});
        }
        // 发送设备会收到命令结果，其余已登录的设备通过推送同步发送记录。
        context.deliveries.push_back(
            {context.command.actor_uid(), std::move(accepted.forward_packet), context.command.actor_device_id()});
    }
    return std::move(accepted.response);
}
seastar::future<protocol::Packet> service::send_text(request_context& context)
{
    co_return stage_message(context, co_await _messages.accept_text(context.command.actor_uid(), context.packet));
}
seastar::future<protocol::Packet> service::send_group_text(request_context& context)
{
    co_return stage_message(context, co_await _messages.accept_group_text(context.command.actor_uid(), context.packet));
}
seastar::future<protocol::Packet> service::send_file(request_context& context)
{
    co_return stage_message(context, co_await _messages.accept_file(context.command.actor_uid(), context.packet));
}
seastar::future<protocol::Packet> service::send_group_file(request_context& context)
{
    co_return stage_message(context, co_await _messages.accept_group_file(context.command.actor_uid(), context.packet));
}
seastar::future<protocol::Packet> service::acknowledge(request_context& context)
{
    auto result =
        co_await _messages.acknowledge(context.command.actor_uid(), context.packet, context.command.actor_device_id());
    if (result.should_forward_read) {
        context.deliveries.push_back({result.sender_uid, std::move(result.read_receipt), {}});
    }
    co_return std::move(result.response);
}
seastar::future<protocol::Packet> service::pull_messages(request_context& context)
{
    return _messages.pull_conversation(context.command.actor_uid(), context.packet);
}
seastar::future<protocol::Packet> service::apply_friend(request_context& context) { return _friends.apply(context); }
seastar::future<protocol::Packet> service::reply_friend(request_context& context) { return _friends.reply(context); }
seastar::future<protocol::Packet> service::pull_friends(request_context& context)
{
    return _friends.pull_friends(context);
}
seastar::future<protocol::Packet> service::pull_friend_applications(request_context& context)
{
    return _friends.pull_applications(context);
}
seastar::future<protocol::Packet> service::create_group(request_context& context) { return _groups.create(context); }
seastar::future<protocol::Packet> service::apply_group(request_context& context) { return _groups.apply(context); }
seastar::future<protocol::Packet> service::reply_group(request_context& context) { return _groups.reply(context); }
seastar::future<protocol::Packet> service::pull_group(request_context& context) { return _groups.pull(context); }
seastar::future<protocol::Packet> service::quit_group(request_context& context) { return _groups.quit(context); }
seastar::future<protocol::Packet> service::kick_group_member(request_context& context) { return _groups.kick(context); }
seastar::future<protocol::Packet> service::upload(request_context& context) { return _files.upload(context); }
seastar::future<protocol::Packet> service::download(request_context& context) { return _files.download(context); }
seastar::future<> service::stop()
{
    _stopping = true;
    _io.begin_stop();
    _driver.abort();
    co_await _io.stop();
    co_await _requests.close();
    co_await _driver.close();
}
} // namespace imm::message_transaction
