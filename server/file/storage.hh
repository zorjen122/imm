#pragma once
#include "protocol.hh"
#include <seastar/core/future.hh>
#include <filesystem>
#include <utility>

namespace imm::file_service
{
// 由拥有对象的 shard 调用。同一个用户和文件 ID 的请求必须逐个完成，避免同时修改临时文件。
// 每次操作返回前会关闭本次打开的文件。
class storage
{
    std::filesystem::path _root;

  public:
    explicit storage(std::filesystem::path root) : _root(std::move(root)) {}
    seastar::future<> start();
    seastar::future<::file::UploadResponse> upload(::file::UploadRequest request);
    seastar::future<::file::DownloadResponse> download(::file::DownloadRequest request);
};
} // namespace imm::file_service
