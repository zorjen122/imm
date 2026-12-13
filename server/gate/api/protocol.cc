#include "api/protocol.hh"
#include "api/email.hh"
#include "Logger.h"
#include "Const.h"
#include <google/protobuf/util/json_util.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <array>
#include <algorithm>

namespace imm::gate_protocol
{
namespace
{
template <typename Request> bool parse(std::string_view body, Request& request)
{
    request.Clear();
    // ProtoJSON 将 optional 字段的 null 视为未提供，因此解码成功后仍须检查 has_*，
    // 并校验取值；默认解析选项会拒绝未知字段及无法转换为目标标量类型的值。
    return google::protobuf::util::JsonStringToMessage(std::string(body), &request).ok();
}
bool credentials(const std::string& username, const std::string& password)
{
    return !username.empty() && username.size() <= 64 && !password.empty() && password.size() <= 128;
}
template <typename Request> int validate_verification(Request& request)
{
    if (!request.has_username() || !request.has_password() || !request.has_email() || !request.has_verifycode() ||
        !credentials(request.username(), request.password())) {
        return ErrorCodes::JsonParser;
    }
    request.set_email(normalize_email(request.email()));
    if (!is_valid_email(request.email())) {
        return ErrorCodes::EmailNotMatch;
    }
    const auto& code = request.verifycode();
    if (code.size() != 6 || !std::ranges::all_of(code, [](char digit) { return digit >= '0' && digit <= '9'; })) {
        return ErrorCodes::VerificationCodeInvalid;
    }
    return 0;
}
http_result error_result(unsigned status, int code, std::string_view stage)
{
    gate_api::error_response response;
    response.set_error(code);
    return {status, encode(response), code, stage};
}
http_result health(std::string_view)
{
    gate_api::health_response response;
    response.set_message("[TEST]");
    return {200, encode(response), 0, {}};
}
template <typename Request>
seastar::future<http_result> invoke(gate_transaction::service& service, std::string body,
                                    seastar::scheduling_group transaction_group)
{
    // 请求从开始解析到响应编码结束，都占一个请求名额和请求体的字节额度。
    // 等 Redis 或数据库时仍算正在处理。permit 析构时归还额度，并让关停流程知道该请求已退出。
    auto permit = service.admit(body.size());
    Request request;
    if (const int error = decode(body, request)) {
        co_return error_result(200, error, "validation");
    }
    // 业务处理使用 transaction 组的 CPU 份额，仍在当前 shard 上运行。
    // 把解码结果交给业务处理协程，调用方等到结果后在原调度组完成响应编码。
    auto response =
        co_await seastar::with_scheduling_group(transaction_group, [&service, request = std::move(request)]() mutable {
            return service.handle(std::move(request));
        });
    co_return http_result{200, encode(response), response.error(), "operation"};
}
// API 的方法、路径和处理方式集中注册；invoke<Request> 通过重载绑定校验和业务函数。
// 新增 API 时补充 protobuf message、decode/handle 重载并在此注册，无须新增 kind 分支。
const std::array registry{
    route{"GET", "/test", immediate_handler{health}},
    route{"POST", "/post-verifycode", asynchronous_handler{invoke<gate_api::verification_request>}},
    route{"POST", "/post-signIn", asynchronous_handler{invoke<gate_api::sign_in_request>}},
    route{"POST", "/post-arrhythmia", asynchronous_handler{invoke<gate_api::gateway_request>}},
    route{"POST", "/post-signUp", asynchronous_handler{invoke<gate_api::sign_up_request>}},
    route{"POST", "/post-forget-password", asynchronous_handler{invoke<gate_api::reset_password_request>}},
};
} // namespace

std::span<const route> routes() { return registry; }
std::string encode(const google::protobuf::Message& response)
{
    std::string body;
    // 使用标准 ProtoJSON：int64 输出十进制字符串，字段名采用 lowerCamelCase；
    // optional 字段只在已设置时输出，因此成功响应也需要显式设置 error = 0。
    const auto status = google::protobuf::util::MessageToJsonString(response, &body);
    if (!status.ok()) {
        throw std::runtime_error("API response encoding failed: " + status.ToString());
    }
    return body;
}
int decode(std::string_view body, gate_api::verification_request& request)
{
    if (!parse(body, request) || !request.has_email()) {
        return ErrorCodes::JsonParser;
    }
    request.set_email(normalize_email(request.email()));
    return is_valid_email(request.email()) ? 0 : ErrorCodes::EmailNotMatch;
}
int decode(std::string_view body, gate_api::sign_in_request& request)
{
    if (!parse(body, request) || !request.has_username() || !request.has_password() ||
        !credentials(request.username(), request.password())) {
        return ErrorCodes::JsonParser;
    }
    return 0;
}
int decode(std::string_view body, gate_api::gateway_request& request)
{
    if (!parse(body, request) || !request.has_uid()) {
        return ErrorCodes::JsonParser;
    }
    return request.uid() > 0 ? 0 : ErrorCodes::UidInvalid;
}
int decode(std::string_view body, gate_api::sign_up_request& request)
{
    return parse(body, request) ? validate_verification(request) : ErrorCodes::JsonParser;
}
int decode(std::string_view body, gate_api::reset_password_request& request)
{
    return parse(body, request) ? validate_verification(request) : ErrorCodes::JsonParser;
}
seastar::future<http_result> dispatch(const route& route_endpoint, gate_transaction::service& service, std::string body,
                                      seastar::scheduling_group transaction_group, unsigned long request_id)
{
    try {
        // 立即处理入口不申请异步业务额度；业务满载时，健康检查仍可在协议组完成。
        if (const auto* immediate = std::get_if<immediate_handler>(&route_endpoint.handler)) {
            co_return (*immediate)(body);
        } else if (const auto* asynchronous = std::get_if<asynchronous_handler>(&route_endpoint.handler)) {
            co_return co_await (*asynchronous)(service, std::move(body), transaction_group);
        } else {
            LOG_ERROR(logger, "[gate/api] Route has no handler request_id={} path={}", request_id, route_endpoint.path);
        }
    } catch (const io::overloaded&) {
        LOG_WARN(logger,
                 "[gate/api] Request rejected because the transaction budget is exhausted request_id={} path={}",
                 request_id, route_endpoint.path);
        co_return error_result(503, ErrorCodes::ResourceExhausted, "admission");
    } catch (const io::stopped&) {
        LOG_WARN(logger, "[gate/api] Request rejected during shutdown request_id={} path={}", request_id,
                 route_endpoint.path);
        co_return error_result(503, ErrorCodes::DependencyUnavailable, "shutdown");
    } catch (const std::exception& error) {
        LOG_ERROR(logger, "[gate/api] Failed while processing request request_id={} path={} error={}", request_id,
                  route_endpoint.path, error.what());
        co_return error_result(200, ErrorCodes::DependencyUnavailable, "operation");
    }
    co_return error_result(500, ErrorCodes::DependencyUnavailable, "dispatch");
}
} // namespace imm::gate_protocol
