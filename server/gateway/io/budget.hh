#pragma once
#include "IoQueue.h"
#include <seastar/core/semaphore.hh>

namespace imm::gateway_io
{
struct capacity_units {
    seastar::semaphore_units<> count;
    seastar::semaphore_units<> bytes;
};
// 同一 shard 的 Message 流共用发送容量。每项工作占一个条目及相应字节数，任一额度不足就立即拒绝。
// 工作排队或等待 I/O 时继续持有额度，额度对象销毁时自动归还。
class budget
{
    seastar::semaphore _count;
    seastar::semaphore _bytes;

  public:
    budget(size_t count, size_t bytes) : _count(count), _bytes(bytes) {}

    // 在信号量现有总容量的约束内调整持有量，它不能把信号量扩容。
    void resize(capacity_units& units, size_t bytes)
    {
        const auto old = units.bytes.count();
        if (bytes > old) {
            auto extra = seastar::try_get_units(_bytes, bytes - old);
            if (!extra) {
                throw io::overloaded();
            }
            units.bytes.adopt(std::move(*extra));
        } else {
            units.bytes.return_units(old - bytes);
        }
    }
    capacity_units acquire(size_t bytes)
    {
        auto count = seastar::try_get_units(_count, 1);
        auto storage = seastar::try_get_units(_bytes, bytes);
        if (!count || !storage) {
            throw io::overloaded();
        }
        return {std::move(*count), std::move(*storage)};
    }
};
} // namespace imm::gateway_io
