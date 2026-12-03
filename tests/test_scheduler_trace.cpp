#include "runtime/engine/scheduler_trace.h"
#include "ninfer/request.h"
#include <nlohmann/json.hpp>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

namespace {
using Json = nlohmann::json;
using namespace ninfer;
using namespace ninfer::runtime;

void require(bool value, const char* message) {
    if (!value) { throw std::runtime_error(message); }
}
std::vector<Json> read(const std::filesystem::path& path) {
    std::ifstream file(path);
    require(bool(file), "trace file missing");
    std::vector<Json> records;
    std::string line;
    while (std::getline(file, line)) { records.push_back(Json::parse(line)); }
    require(!records.empty(), "trace file is empty");
    return records;
}
void pace() { std::this_thread::sleep_for(std::chrono::milliseconds(3)); }

void protect_model(const std::filesystem::path& directory) {
    const auto artifact = directory / "model.ninfer";
    { std::ofstream file(artifact); file << "model bytes"; }
    const auto rejects = [&](const std::filesystem::path& target) {
        bool refused = false;
        try { validate_scheduler_trace_destination(target.string(), artifact); }
        catch (const std::invalid_argument&) { refused = true; }
        require(refused, "trace destination may overwrite a model alias");
    };
    rejects(artifact);
    rejects(directory / "." / "model.ninfer");
    std::error_code error;
    const auto symlink = directory / "model-symlink";
    std::filesystem::create_symlink(artifact, symlink, error);
    if (!error) { rejects(symlink); }
    error.clear();
    const auto hardlink = directory / "model-hardlink";
    std::filesystem::create_hard_link(artifact, hardlink, error);
    if (!error) { rejects(hardlink); }
    validate_scheduler_trace_destination((directory / "safe.jsonl").string(), artifact);
    validate_scheduler_trace_destination("", artifact);
    std::ifstream file(artifact);
    std::string contents;
    std::getline(file, contents);
    require(contents == "model bytes", "model bytes changed during destination validation");
}

void basic(const std::filesystem::path& path) {
    SchedulerTraceContext context;
    context.request_id = "http-1";
    context.agent_id = "agent \"one\"\nline";
    context.session_id = std::string("s\0id", 4);
    // Truncating this label cuts a UTF-8 codepoint. JSON must remain valid and flag the truncation.
    context.parent_agent_id = std::string(254, 'p') + "\xe2\x82\xac";
    {
        SchedulerTrace a(path.string(), "test", 2);
        SchedulerTrace b(path.string(), "other", 2);
        pace();
        a.state(1, TraceState::Queued, -1, context, 64, 0); pace();
        a.state(1, TraceState::PrefillReady, 0, context, 64, 0); pace();
        const TraceMember member{1, 0};
        {
            SchedulerTraceStep step(a, TracePhase::Prefill, std::span(&member, 1));
            pace();
            step.finish(64);
        }
        pace();
        a.state(1, TraceState::DecodeReady, 0, context, 64, 1); pace();
        {
            SchedulerTraceStep step(a, TracePhase::Draft, std::span(&member, 1), TraceScope::Round);
            pace();
        }
        pace();
        try {
            SchedulerTraceStep step(a, TracePhase::Decode, std::span(&member, 1));
            pace();
            throw std::runtime_error("test failure");
        } catch (const std::runtime_error&) {}
        pace();
        a.state(1, TraceState::Error, 0, context, 64, 1); pace();
        b.state(1, TraceState::Queued, -1, {}, 32, 0); pace();
        b.state(1, TraceState::Cancelled, -1, {}, 32, 0); pace();
        a.counters(0, 0, 0, 0, 128); pace();
        require(a.healthy() && b.healthy(), "healthy writer reported failure");
        require(a.dropped() == 0, "basic paced capture lost records");
    }
    const auto records = read(path);
    int starts = 0, ends = 0, engines = 0, states = 0, begins = 0, steps = 0;
    std::uint64_t seq = 0, ts = 0;
    bool failed_step = false, truncated = false, namespaced = false, draft = false;
    std::string capture;
    for (const auto& record : records) {
        require(record.at("schema_version") == 1, "wrong schema version");
        require(record.at("ts_us").get<std::uint64_t>() >= ts, "timestamps went backwards");
        ts = record.at("ts_us");
        if (!capture.empty()) {
            require(record.at("capture_id") == capture, "shared file had two captures");
            require(record.at("seq").get<std::uint64_t>() > seq, "sequence did not increase");
        }
        capture = record.at("capture_id");
        seq = record.at("seq");
        const std::string type = record.at("type");
        if (type == "capture_start") { ++starts; require(record.at("wall_unix_us") > 0, "no UTC origin"); }
        if (type == "capture_end") { ++ends; require(record.at("complete") == true, "unclean capture"); }
        if (type == "engine_start") { ++engines; }
        if (type == "request_state") {
            ++states;
            if (record.at("external_id") == "http-1") {
                require(record.at("agent_id") == context.agent_id, "agent escaping changed bytes");
                require(record.at("session_id") == context.session_id, "NUL label was truncated");
                truncated = truncated || record.at("labels_truncated").get<bool>();
            } else {
                namespaced = record.at("request_id") == "e2:1";
            }
        }
        if (type == "step_begin") {
            ++begins;
            require(record.at("members").at(0).at("request_id") == "e1:1", "wrong step member");
            if (record.at("phase") == "draft") {
                draft = true;
                require(record.at("scope") == "round", "draft scope claimed one physical batch");
            } else {
                require(record.at("scope") == "exact", "wrong step fidelity");
            }
        }
        if (type == "step_end") {
            ++steps;
            failed_step |= !record.at("success").get<bool>();
            require(!record.contains("generated_tokens"), "unknown output count was invented");
            if (!record.at("success").get<bool>()) {
                require(!record.contains("prompt_tokens"), "failed step invented a prompt count");
            }
        }
        require(type != "loss", "basic trace contains loss");
    }
    require(starts == 1 && ends == 1 && engines == 2, "shared sink lifecycle is wrong");
    require(states == 6 && begins == 3 && steps == 3, "record count is wrong");
    require(failed_step && truncated && namespaced && draft, "exception/label/identity/draft check failed");
}

void overflow(const std::filesystem::path& path) {
    constexpr int threads = 8, each = 2000;
    std::uint64_t total_dropped = 0;
    {
        SchedulerTrace trace(path.string(), "overflow", 2, 2);
        std::vector<std::thread> producers;
        for (int thread = 0; thread < threads; ++thread) {
            producers.emplace_back([&, thread] {
                for (int i = 0; i < each; ++i) {
                    const auto id = std::uint64_t(thread * each + i + 1);
                    trace.state(id, TraceState::Queued, -1, {}, static_cast<std::uint32_t>(id),
                                static_cast<std::uint32_t>(id * 3));
                }
            });
        }
        for (auto& producer : producers) { producer.join(); }
        total_dropped = trace.dropped();
        require(total_dropped > 0, "bounded stress did not exercise loss");
    }
    const auto records = read(path);
    std::uint64_t states = 0, loss = 0, seq = 0;
    std::uint64_t ts = 0;
    std::unordered_set<std::string> identities;
    bool first = true;
    for (const auto& record : records) {
        const auto current = record.at("seq").get<std::uint64_t>();
        require(first || current > seq, "loss records have duplicate sequence numbers");
        first = false; seq = current;
        require(record.at("ts_us").get<std::uint64_t>() >= ts, "concurrent timestamps went backwards");
        ts = record.at("ts_us");
        if (record.at("type") == "request_state") {
            ++states;
            const auto identity = record.at("request_id").get<std::string>();
            require(identities.insert(identity).second, "a concurrently recorded request was duplicated");
            const auto id = std::stoull(identity.substr(identity.find(':') + 1));
            require(id >= 1 && id <= threads * each, "invalid concurrent request identity");
            require(record.at("prompt_tokens") == id && record.at("generated_tokens") == id * 3,
                    "concurrent ring reuse mixed event payloads");
        }
        if (record.at("type") == "loss") {
            loss += record.at("count").get<std::uint64_t>();
            require(record.at("invalidate_open_intervals") == true, "loss did not invalidate continuity");
        }
    }
    require(states + loss == threads * each, "events disappeared without loss accounting");
    require(loss == total_dropped, "reported loss count disagrees with producer count");
    require(records.back().at("type") == "capture_end", "shutdown did not drain");
    require(records.back().at("dropped_events") == total_dropped, "final loss count is wrong");
    require(records.back().at("complete") == false, "loss capture claims complete");
}

void single_producer(const std::filesystem::path& path) {
    // More capacity than all emissions: a single producer must not lose merely because
    // the consumer is draining at the same time. This tests the former writer-lock loss.
    constexpr std::uint32_t count = 8192;
    {
        SchedulerTrace trace(path.string(), "single-producer", 2, count * 2);
        for (std::uint32_t i = 1; i <= count; ++i) {
            trace.state(i, TraceState::Queued, -1, {}, i, i * 7);
        }
        require(trace.dropped() == 0, "single producer lost despite enough buffer capacity");
    }
    auto records = read(path);
    std::uint32_t seen = 0;
    for (const auto& record : records) {
        require(record.at("type") != "loss", "writer contention produced a loss record");
        if (record.at("type") != "request_state") { continue; }
        ++seen;
        require(record.at("request_id") == "e1:" + std::to_string(seen),
                "single-producer order or identity changed");
        require(record.at("prompt_tokens") == seen && record.at("generated_tokens") == seen * 7,
                "single-producer payload changed while draining");
    }
    require(seen == count && records.back().at("complete") == true,
            "single-producer shutdown did not drain every observation");
}

void control_wraparound(const std::filesystem::path& path) {
    constexpr std::uint32_t engines = 128;
    {
        SchedulerTrace anchor(path.string(), "anchor", 2, 2);
        for (std::uint32_t i = 0; i < engines; ++i) {
            SchedulerTrace other(path.string(), "wrap-" + std::to_string(i), 2, 2);
        }
        require(anchor.dropped() == 0, "reliable lifecycle events lost during ring wraparound");
    }
    auto records = read(path);
    std::uint32_t starts = 0, ends = 0;
    std::unordered_set<std::string> active;
    std::uint64_t seq = 0;
    bool first = true;
    for (const auto& record : records) {
        auto current = record.at("seq").get<std::uint64_t>();
        require(first || current > seq, "wraparound repeated a sequence number");
        first = false; seq = current;
        const auto type = record.at("type").get<std::string>();
        require(type != "loss", "wraparound lost a lifecycle event");
        if (type == "engine_start") {
            auto id = record.at("engine_id").get<std::string>();
            require(active.insert(id).second, "engine start duplicated under ring reuse");
            auto family = starts == 0 ? "anchor" : "wrap-" + std::to_string(starts - 1);
            require(record.at("family") == family, "lifecycle payload changed during ring reuse");
            ++starts;
        } else if (type == "engine_end") {
            require(active.erase(record.at("engine_id").get<std::string>()) == 1,
                    "engine ended before it started under ring reuse");
            ++ends;
        }
    }
    require(starts == engines + 1 && ends == starts && active.empty(),
            "shutdown lost pending lifecycle events");
}
} // namespace

int main() {
    const auto directory = std::filesystem::temp_directory_path() /
        ("ninfer-trace-test-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    try {
        std::filesystem::create_directories(directory);
        {
            SchedulerTrace off("", "test", 2);
            require(!off.enabled() && off.healthy() && off.dropped() == 0, "disabled recorder is active");
            require(off.begin(TracePhase::Decode, {}) == 0, "disabled recorder created a step");
            off.state(1, TraceState::Queued, -1, {}, 1, 0);
        }
        bool refused = false;
        try { SchedulerTrace bad((directory / "missing" / "trace.jsonl").string(), "test", 2); }
        catch (const std::runtime_error&) { refused = true; }
        require(refused, "unwritable trace path did not fail startup");
        protect_model(directory);
        require(scheduler_trace_error_state(std::make_exception_ptr(
                    RequestError(RequestErrorKind::Cancelled, "cancelled"))) == TraceState::Cancelled,
                "cancelled exception was reported as an error");
        require(scheduler_trace_error_state(std::make_exception_ptr(
                    RequestError(RequestErrorKind::QueueTimeout, "timeout"))) == TraceState::Error,
                "queue timeout was reported as cancellation");
        basic(directory / "basic.jsonl");
        overflow(directory / "overflow.jsonl");
        single_producer(directory / "single-producer.jsonl");
        control_wraparound(directory / "control-wraparound.jsonl");
        std::filesystem::remove_all(directory);
        std::cout << "scheduler trace: lifecycle, shared sink, JSON/UTF-8, exception, disabled, "
                     "startup error, bounded concurrent loss, single-producer fidelity, ring wraparound "
                     "and shutdown checks passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "scheduler trace test: " << error.what() << " (artifacts: " << directory << ")\n";
        return 1;
    }
}
