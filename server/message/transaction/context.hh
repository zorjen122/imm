#pragma once
#include "transport/server.hh"
#include "TcpMessageCodec.h"

namespace imm::message_transaction
{
struct delivery {
    int64_t recipient_uid{};
    protocol::Packet packet;
    std::string excluded_device_id;
};
// 一次命令的上下文由处理该命令的协程持有，直到回复和在线投递都结束。
// 业务处理器只把待推送的数据放进 deliveries。命令结果和推送结果在随后分别处理。
struct request_context {
    message_transport::stream_route origin;
    gateway::CommandEnvelope command;
    protocol::Packet packet;
    std::vector<delivery> deliveries;
};
} // namespace imm::message_transaction
