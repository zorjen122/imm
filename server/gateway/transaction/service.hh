#pragma once
#include "io/driver.hh"
#include "IoQueue.h"
#include <seastar/core/gate.hh>
#include <seastar/core/scheduling.hh>

namespace imm::gateway_transport
{
class connection;
}
namespace imm::gateway_transaction
{
struct request_permit {
    seastar::gate::holder lifetime;
    gateway_io::capacity_units capacity;
};

// 每个 Gateway shard 有一个事务服务。它处理本 shard 的客户端登录和请求转发。
// 需要访问 Redis、MySQL 或 Message 时，先把参数交给 I/O 队列，再等待对应的结果。
class service
{
    gateway_io::options _options;
    gateway_io::driver _driver;
    io::operation_queue<gateway_io::driver, gateway_io::io_operation> _io;
    gateway_io::budget _requests_budget;
    seastar::gate _requests;
    seastar::scheduling_group _transaction;
    bool _stopping{};

  public:
    service(gateway_io::options config, seastar::scheduling_group transaction, seastar::scheduling_group io_group);
    gateway_io::driver& driver() { return _driver; }
    request_permit admit(size_t bytes);
    seastar::future<> start(std::function<gateway::ClientForwardStatus(const gateway::ClientForwardEnvelope&)> forward);
    seastar::future<> wait_ready();
    seastar::future<> login(std::shared_ptr<gateway_transport::connection> connection, protocol::ClientRequest request);
    seastar::future<> forward(std::shared_ptr<gateway_transport::connection> connection,
                              protocol::ClientRequest request);
    seastar::future<> remove(int64_t uid, gateway::SessionLease lease);
    void abort();
    void cancel(const std::string& connection_id);
    seastar::future<bool> refresh(int64_t uid, gateway::SessionLease lease);
    seastar::future<> stop();
};
} // namespace imm::gateway_transaction
