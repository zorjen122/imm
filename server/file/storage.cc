#include "storage.hh"
#include "Logger.h"
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/core/file.hh>
#include <seastar/core/do_with.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <algorithm>
#include <cstring>
#include <cerrno>
#include <string_view>
#include <memory>
#include <optional>
#include <openssl/evp.h>
#include <stdexcept>
#include <system_error>

namespace imm::file_service
{
namespace
{
seastar::future<std::optional<uint64_t>> file_size(std::string path)
{
    try {
        const auto stat = co_await seastar::file_stat(path);
        co_return stat.size;
    } catch (const std::system_error& error) {
        if (error.code().value() == ENOENT) {
            co_return std::nullopt;
        }
        throw;
    }
}
seastar::future<std::string> read_range(seastar::file& file, uint64_t offset, std::size_t count)
{
    auto bytes = co_await file.dma_read_bulk<char>(offset, count);
    const auto size = std::min(count, bytes.size());
    co_return std::string(bytes.get(), size);
}
seastar::future<std::string> sha256(seastar::file& file, uint64_t size)
{
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!context || EVP_DigestInit_ex(context.get(), EVP_sha256(), nullptr) != 1) {
        throw std::runtime_error("cannot initialize sha256");
    }
    for (uint64_t offset = 0; offset < size;) {
        auto bytes = co_await read_range(file, offset, std::min<uint64_t>(65536, size - offset));
        if (bytes.empty() || EVP_DigestUpdate(context.get(), bytes.data(), bytes.size()) != 1) {
            throw std::runtime_error("cannot hash file");
        }
        offset += bytes.size();
        // 摘要计算占用 CPU。如果连续处理大文件，同一 shard 上的其他请求要等很久。
        // 每块处理完都给调度器一次机会，有需要时让其他任务先运行。
        co_await seastar::coroutine::maybe_yield();
    }
    std::string digest(32, '\0');
    unsigned length{};
    if (EVP_DigestFinal_ex(context.get(), reinterpret_cast<unsigned char*>(digest.data()), &length) != 1 ||
        length != 32) {
        throw std::runtime_error("cannot finish sha256");
    }
    co_return digest;
}
// 打开成功后由 do_with 持有文件。读写或校验的 future 完成后，再等待 close()。
// 操作失败时也会走这个关闭步骤。
template <typename Function> auto with_file(std::string path, seastar::open_flags flags, Function function)
{
    return seastar::open_file_dma(path, flags).then([function = std::move(function)](seastar::file file) mutable {
        return seastar::do_with(std::move(file), [function = std::move(function)](seastar::file& owned) mutable {
            return function(owned).finally([&owned] { return owned.close(); });
        });
    });
}
seastar::future<> append(seastar::file& file, uint64_t offset, std::string_view data)
{
    if (data.empty()) {
        co_return;
    }
    const auto alignment = file.disk_write_dma_alignment();
    const auto begin = offset / alignment * alignment;
    const auto end = (offset + data.size() + alignment - 1) / alignment * alignment;
    auto buffer = seastar::temporary_buffer<char>::aligned(file.memory_dma_alignment(), end - begin);
    std::memset(buffer.get_write(), 0, buffer.size());
    // DMA 要求写入起点按块对齐。若续传偏移落在块中间，就从该块起点重新写。
    // 先把该块前面已经上传的字节读回来，和新字节一起写，保留旧内容。
    if (begin < offset) {
        auto prefix = co_await read_range(file, begin, offset - begin);
        if (prefix.size() != offset - begin) {
            throw std::runtime_error("cannot read upload tail");
        }
        std::memcpy(buffer.get_write(), prefix.data(), prefix.size());
    }
    std::memcpy(buffer.get_write() + offset - begin, data.data(), data.size());
    const auto written = co_await file.dma_write(begin, buffer.get(), buffer.size());
    if (written != buffer.size()) {
        throw std::runtime_error("short file write");
    }
    // 最后一块可能为了对齐多写了零。裁掉补齐部分，让下次读取文件大小时能得到真正的续传偏移。
    co_await file.truncate(offset + data.size());
}
seastar::future<std::string> write_and_hash(seastar::file& file, const ::file::UploadRequest& request, uint64_t current,
                                            uint64_t next)
{
    co_await append(file, current, request.data());
    if (request.complete() && next == static_cast<uint64_t>(request.file().file_size())) {
        co_return co_await sha256(file, next);
    }
    co_return std::string{};
}
} // namespace
seastar::future<> storage::start() { return seastar::recursive_touch_directory(_root.string()); }
seastar::future<::file::UploadResponse> storage::upload(::file::UploadRequest request)
{
    ::file::UploadResponse response;
    response.set_user_id(request.user_id());
    response.set_status(::file::FAILED);
    const auto object = (_root / object_key(request.user_id(), request.file().file_id())).string();
    const auto partial = object + ".part";
    co_await seastar::recursive_touch_directory((_root / std::to_string(request.user_id())).string());
    // 客户端可能在上传完成后没收到响应。如果正式文件已经存在，核对长度和校验值。
    // 两者一致就回复上传完成，存在差异则拒绝这次请求并保留正式文件。
    if (const auto completed = co_await file_size(object)) {
        const auto digest = co_await with_file(object, seastar::open_flags::ro,
                                               [size = *completed](seastar::file& file) { return sha256(file, size); });
        if (*completed != static_cast<uint64_t>(request.file().file_size()) || digest != request.file().sha256()) {
            response.set_message("completed file metadata mismatch");
        } else {
            response.set_status(::file::SUCCESS);
            response.set_next_offset(*completed);
        }
        co_return response;
    }
    const auto current = (co_await file_size(partial)).value_or(0);
    // 请求偏移与临时文件大小不一致时，本次先返回服务端已有的写入位置。
    // 如果客户端从更早的位置重发了数据，先核对重叠字节。内容不一致时直接拒绝请求。
    if (static_cast<uint64_t>(request.offset()) != current) {
        if (static_cast<uint64_t>(request.offset()) < current && !request.data().empty()) {
            const auto count = std::min<uint64_t>(request.data().size(), current - request.offset());
            const auto existing = co_await with_file(
                partial, seastar::open_flags::ro,
                [offset = request.offset(), count](seastar::file& file) { return read_range(file, offset, count); });
            if (existing != std::string_view(request.data()).substr(0, count)) {
                response.set_message("retried chunk does not match stored bytes");
                co_return response;
            }
        }
        response.set_status(::file::PARTIAL);
        response.set_next_offset(current);
        response.set_message("upload offset differs from stored progress");
        LOG_DEBUG(logger,
                  "[file/upload] Resuming from stored offset uid={} file_id={} requested_offset={} next_offset={}",
                  request.user_id(), request.file().file_id(), request.offset(), current);
        co_return response;
    }
    if (current > static_cast<uint64_t>(request.file().file_size()) ||
        request.data().size() > static_cast<uint64_t>(request.file().file_size()) - current) {
        response.set_message("chunk exceeds declared size");
        co_return response;
    }
    const auto next = current + request.data().size();
    const auto digest = co_await with_file(
        partial, seastar::open_flags::rw | seastar::open_flags::create,
        [&request, current, next](seastar::file& file) { return write_and_hash(file, request, current, next); });
    if (request.complete() && next == static_cast<uint64_t>(request.file().file_size())) {
        if (digest != request.file().sha256()) {
            response.set_message("file sha256 mismatch");
            co_return response;
        }
        // 下载只查正式文件名。数据写完且摘要校验通过后，再把临时文件改为正式名称。
        co_await seastar::rename_file(partial, object);
        LOG_DEBUG(logger, "[file/upload] Verified checksum and finalized object uid={} file_id={} bytes={}",
                  request.user_id(), request.file().file_id(), next);
        response.set_status(::file::SUCCESS);
    } else {
        response.set_status(::file::PARTIAL);
    }
    response.set_next_offset(next);
    co_return response;
}
seastar::future<::file::DownloadResponse> storage::download(::file::DownloadRequest request)
{
    ::file::DownloadResponse response;
    response.set_status(::file::FAILED);
    const auto object = (_root / object_key(request.user_id(), request.file().file_id())).string();
    const auto size = co_await file_size(object);
    if (!size) {
        response.set_message("file unavailable");
        co_return response;
    }
    if (static_cast<uint64_t>(request.offset()) > *size) {
        response.set_message("offset exceeds file size");
        co_return response;
    }
    const auto count = std::min<uint64_t>(std::max<int64_t>(request.limit(), 1),
                                          std::min<uint64_t>(max_chunk_size, *size - request.offset()));
    std::string data;
    if (count != 0) {
        data = co_await with_file(
            object, seastar::open_flags::ro,
            [offset = request.offset(), count](seastar::file& file) { return read_range(file, offset, count); });
        if (data.size() != count) {
            throw std::runtime_error("short file read");
        }
    }
    response.set_next_offset(request.offset() + data.size());
    response.set_complete(response.next_offset() == static_cast<int64_t>(*size));
    response.set_data(std::move(data));
    response.set_status(::file::SUCCESS);
    co_return response;
}
} // namespace imm::file_service
