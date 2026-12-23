#pragma once
#include <cassert>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace imm::message_route
{
// Gateway 用此函数选择 Message 的监听端口，Message 用它校验流到达的 shard。
// 两端用相同的散列算法，给定相同的 Gateway ID 和 shard 数就能独立得到相同结果。
// 调用方须先保证 shard_count 大于 0，并另行校验端口范围。
inline unsigned owner_shard(std::string_view gateway_id, unsigned shard_count)
{
    assert(shard_count > 0);
    uint64_t hash = 14695981039346656037ULL;
    for (unsigned char byte : gateway_id) {
        hash = (hash ^ byte) * 1099511628211ULL;
    }
    return hash % shard_count;
}
// nodes 按节点 ID 排序，包含 State 下发的完整有效节点集合。
inline const std::string& owner_node(int64_t key, std::span<const std::string> nodes)
{
    assert(key >= 0 && !nodes.empty());
    return nodes[static_cast<uint64_t>(key) % nodes.size()];
}
} // namespace imm::message_route
