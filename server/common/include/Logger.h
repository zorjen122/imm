#pragma once

#include "spdlog/common.h"
#include "spdlog/spdlog.h"

#include <cstdlib>
#include <filesystem>
#include <memory>
#include <mutex>
#include <spdlog/sinks/daily_file_sink.h>
#include <spdlog/sinks/stdout_color_sinks.h>
#include <string>
#include <string_view>

namespace imm
{

#define LOG_DEBUG(logger, ...) (spdlog::default_logger_raw()->debug(__VA_ARGS__))
#define LOG_TRACE(logger, ...) (spdlog::default_logger_raw()->trace(__VA_ARGS__))
#define LOG_INFO(logger, ...) (spdlog::default_logger_raw()->info(__VA_ARGS__))
#define LOG_WARN(logger, ...) (spdlog::default_logger_raw()->warn(__VA_ARGS__))
#define LOG_ERROR(logger, ...) (spdlog::default_logger_raw()->error(__VA_ARGS__))

class Logger final
{
  public:
    enum class Service {
        File,
        Gate,
        Gateway,
        Message,
        State,
    };

    static Logger& instance()
    {
        static Logger logger;
        return logger;
    }

    void initialize(const std::filesystem::path& executable, Service service)
    {
        std::call_once(initializationFlag, [this, &executable, service] {
            const std::string name{serviceName(service)};
            const auto logRoot = std::filesystem::weakly_canonical(executable).parent_path() / "logs";
            const auto node = node_name();
            const auto file = node.empty() ? name : name + "-" + node;
            serviceLogger_ = createLogger(file, logRoot / name);
            spdlog::set_default_logger(serviceLogger_);
        });
    }

    void setLevel(spdlog::level::level_enum level)
    {
        spdlog::set_level(level);
        serviceLogger_->set_level(level);
    }

    std::string levelString()
    {
        std::string result{};
        result += "\nService log level: ";
        result += spdlog::level::to_string_view(serviceLogger_->level()).data();
        result += "\n";
        return result;
    }

    std::shared_ptr<spdlog::logger>& logger() { return serviceLogger_; }

    Logger(const Logger&) = delete;
    Logger& operator=(const Logger&) = delete;

  private:
    Logger() = default;

    static std::string_view serviceName(Service service)
    {
        switch (service) {
        case Service::File:
            return "file";
        case Service::Gate:
            return "gate";
        case Service::Gateway:
            return "gateway";
        case Service::Message:
            return "message";
        case Service::State:
            return "state";
        }
    }

    static std::string node_name()
    {
        std::string name;
        if (const auto* node = std::getenv("IMM_NODE")) {
            for (const unsigned char byte : std::string_view(node)) {
                if ((byte >= 'a' && byte <= 'z') || (byte >= 'A' && byte <= 'Z') || (byte >= '0' && byte <= '9') ||
                    byte == '-') {
                    name += static_cast<char>(byte);
                } else {
                    name += fmt::format("_{:02x}", byte);
                }
            }
        }
        return name;
    }

    static std::shared_ptr<spdlog::logger> createLogger(const std::string& name, const std::filesystem::path& path)
    {
        auto outSink = std::make_shared<spdlog::sinks::stdout_color_sink_mt>();
        outSink->set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] [%n pid=%P thread=%t] %v");

        std::filesystem::create_directories(path);
        auto fileSink =
            std::make_shared<spdlog::sinks::daily_file_sink_mt>((path / (name + ".log")).string(), 0, 0, false, 15);
        fileSink->set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] [%n pid=%P thread=%t] %v");

        auto logger = std::make_shared<spdlog::logger>(name, spdlog::sinks_init_list{outSink, fileSink});
        return logger;
    }

    std::once_flag initializationFlag;
    std::shared_ptr<spdlog::logger> serviceLogger_;
};

inline auto& logger = Logger::instance().logger();

}; // namespace imm
