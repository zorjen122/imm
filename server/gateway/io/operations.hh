#pragma once
#include "gateway_message.pb.h"
#include <seastar/core/future.hh>
#include <optional>
#include <variant>

namespace imm::gateway_io
{
struct validate_token {
    using result_type = bool;
    int64_t uid;
    std::string token;
    size_t byte_size() const { return token.size(); }
};
struct prepare_profile {
    using result_type = bool;
    protocol::LoginRequest login;
    size_t byte_size() const { return login.ByteSizeLong(); }
};
struct register_device {
    using result_type = bool;
    int64_t uid;
    std::string device_id;
    size_t byte_size() const { return device_id.size(); }
};
struct bound_session {
    gateway::SessionLease current;
    std::optional<gateway::SessionLease> previous;
};
struct bind_session {
    using result_type = bound_session;
    int64_t uid;
    gateway::SessionLease route;
    size_t byte_size() const { return route.ByteSizeLong(); }
};
struct refresh_session {
    using result_type = bool;
    int64_t uid;
    gateway::SessionLease route;
    size_t byte_size() const { return route.ByteSizeLong(); }
};
struct clear_session {
    using result_type = void;
    int64_t uid;
    gateway::SessionLease route;
    size_t byte_size() const { return route.ByteSizeLong(); }
};
// 将命令放入 Message 流的发送队列后，I/O 消费者随即返回 ticket，可以继续接下一项。
// 等待远端回复由业务协程负责。在此期间，driver 的在途表保留完成通知和请求额度。
struct command_ticket {
    seastar::future<gateway::CommandResult> result;
};
struct send_command {
    using result_type = command_ticket;
    gateway::CommandEnvelope command;
    size_t byte_size() const { return command.ByteSizeLong(); }
};
using io_operation = std::variant<validate_token, prepare_profile, register_device, bind_session, refresh_session,
                                  clear_session, send_command>;
} // namespace imm::gateway_io
