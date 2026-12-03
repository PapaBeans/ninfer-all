#include "runtime/engine/scheduler_trace.h"

#include "ninfer/request.h"
#include <nlohmann/json.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <vector>

namespace ninfer::runtime {
namespace {
using Clock = std::chrono::steady_clock;
using Json = nlohmann::json;

enum class Kind : std::uint8_t { EngineStart, EngineEnd, State, Begin, End, Counters };
struct Label {
    std::array<char, SchedulerTrace::kMaximumLabelBytes + 1> bytes{};
    bool set(std::string_view value) noexcept {
        const auto count = std::min(value.size(), bytes.size() - 1);
        if (count != 0) { std::memcpy(bytes.data(), value.data(), count); }
        bytes[count] = '\0';
        // JSON escapes embedded NUL correctly: length is retained separately.
        length = static_cast<std::uint16_t>(count);
        return value.size() > count;
    }
    std::uint16_t length = 0;
    [[nodiscard]] std::string text() const { return std::string(bytes.data(), length); }
};
struct Event {
    Kind kind{};
    std::uint64_t engine = 0, seq = 0, ts = 0, lost_before = 0;
    std::uint64_t request = 0, step = 0, kv_tokens = 0;
    TraceState state{};
    TracePhase phase{};
    TraceScope scope{};
    std::int32_t lane = -1;
    std::uint32_t prompt = 0, generated = 0, reused = 0;
    std::array<std::uint32_t, 4> counts{};
    std::array<TraceMember, kMaximumConcurrency> members{};
    std::uint32_t member_count = 0;
    std::array<Label, 4> labels{};
    bool success = true, truncated = false;
    bool prompt_known = false, generated_known = false;
};

const char* state_name(TraceState state) noexcept {
    switch (state) {
    case TraceState::Queued: return "queued";
    case TraceState::Materializing: return "materializing";
    case TraceState::PrefillReady: return "prefill_ready";
    case TraceState::DecodeReady: return "decode_ready";
    case TraceState::ControlReady: return "control_ready";
    case TraceState::CaptureWait: return "capture_wait";
    case TraceState::KvWait: return "kv_wait";
    case TraceState::GrammarWait: return "grammar_wait";
    case TraceState::TerminalPending: return "terminal_pending";
    case TraceState::Completed: return "completed";
    case TraceState::Cancelled: return "cancelled";
    case TraceState::Error: return "error";
    }
    return "unknown";
}
const char* phase_name(TracePhase phase) noexcept {
    switch (phase) {
    case TracePhase::Prefill: return "prefill";
    case TracePhase::Decode: return "decode";
    case TracePhase::Draft: return "draft";
    case TracePhase::Control: return "control";
    case TracePhase::Materialize: return "materialize";
    }
    return "unknown";
}
const char* scope_name(TraceScope scope) noexcept {
    switch (scope) {
    case TraceScope::Exact: return "exact";
    case TraceScope::Round: return "round";
    case TraceScope::Candidates: return "candidates";
    }
    return "unknown";
}
std::string identity(std::uint64_t engine, std::uint64_t id) {
    return "e" + std::to_string(engine) + ":" + std::to_string(id);
}
} // namespace

class SchedulerTraceSink {
public:
    SchedulerTraceSink(const std::string& path, std::size_t capacity)
        : started_(Clock::now()),
          wall_(std::chrono::duration_cast<std::chrono::microseconds>(
              std::chrono::system_clock::now().time_since_epoch()).count()),
          buffer_(capacity), file_(path, std::ios::out | std::ios::app) {
        if (!file_) { throw std::runtime_error("cannot open scheduler trace: " + path); }
        static std::atomic<std::uint64_t> captures{0};
        capture_ = std::to_string(wall_) + "-" + std::to_string(++captures);
        write(Json{{"type", "capture_start"}, {"schema_version", 1},
                   {"capture_id", capture_}, {"ts_us", 0}, {"seq", 0},
                   {"wall_unix_us", wall_}, {"clock", "steady_clock"},
                   {"timing", "host_observed"}, {"buffer_capacity", capacity},
                   {"buffer_bytes", capacity * sizeof(Event)},
                   {"max_label_bytes", SchedulerTrace::kMaximumLabelBytes}});
        file_.flush();
        if (!file_) { throw std::runtime_error("cannot initialize scheduler trace: " + path); }
        worker_ = std::thread([this] { drain(); });
    }
    ~SchedulerTraceSink() {
        stopping_.store(true, std::memory_order_release);
        ready_.notify_all();
        if (worker_.joinable()) { worker_.join(); }
    }

    [[nodiscard]] std::uint64_t now() const noexcept {
        return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
            Clock::now() - started_).count());
    }
    std::uint64_t register_engine(std::string_view family, std::uint32_t concurrency) {
        const auto engine = next_engine_.fetch_add(1, std::memory_order_relaxed);
        Event event;
        event.kind = Kind::EngineStart;
        event.engine = engine;
        event.truncated = event.labels[0].set(family);
        event.counts[0] = concurrency;
        push_control(event);
        return engine;
    }
    void unregister_engine(std::uint64_t engine) noexcept {
        Event event;
        event.kind = Kind::EngineEnd;
        event.engine = engine;
        try { push_control(event); } catch (...) { drop(); }
    }

    // Called on scheduler threads: no allocation, blocking lock, serialization or file access.
    void push(Event& event) noexcept {
        if (failed_.load(std::memory_order_relaxed)) { drop(); return; }
        try {
            std::unique_lock lock(producers_, std::defer_lock);
            // A short bounded retry absorbs overlapping producers without waiting for an
            // owner, sleeping or yielding. The consumer never contends for this lock.
            for (unsigned attempt = 0; attempt < 8 && !lock.owns_lock(); ++attempt) {
                (void)lock.try_lock();
            }
            if (!lock || full() || stopping_.load(std::memory_order_relaxed)) { drop(); return; }
            enqueue(event);
            lock.unlock();
            ready_.notify_one();
        } catch (...) { drop(); }
    }
    [[nodiscard]] bool healthy() const noexcept { return !failed_.load(std::memory_order_relaxed); }
    [[nodiscard]] std::uint64_t dropped() const noexcept {
        return dropped_.load(std::memory_order_relaxed);
    }

private:
    void drop() noexcept {
        lost_.fetch_add(1, std::memory_order_relaxed);
        dropped_.fetch_add(1, std::memory_order_relaxed);
    }
    // Producers are serialized, but the writer never takes their lock. Publishing a write
    // releases the completed Event; publishing a read releases the copied slot for reuse.
    [[nodiscard]] bool full() const noexcept {
        return written_.load(std::memory_order_relaxed) - read_.load(std::memory_order_acquire)
            == buffer_.size();
    }
    void enqueue(Event& event) noexcept {
        event.ts = now();
        event.lost_before = lost_.exchange(0, std::memory_order_relaxed);
        if (event.lost_before != 0) { ++next_seq_; }
        event.seq = next_seq_++;
        const auto position = written_.load(std::memory_order_relaxed);
        buffer_[position % buffer_.size()] = event;
        written_.store(position + 1, std::memory_order_release);
    }
    // Only construction/destruction uses this reliable slow path, never scheduler work.
    void push_control(Event& event) {
        std::unique_lock lock(producers_);
        // The consumer does not acquire producers_, so a timed wait also handles a
        // notification between the predicate check and sleeping. This path is startup/
        // shutdown only; scheduler producers never wait for capacity.
        while (full() && !failed_.load(std::memory_order_relaxed) &&
               !stopping_.load(std::memory_order_relaxed)) {
            space_.wait_for(lock, std::chrono::milliseconds(100));
        }
        if (failed_.load(std::memory_order_relaxed) || stopping_.load(std::memory_order_relaxed)) {
            drop(); return;
        }
        enqueue(event);
        lock.unlock();
        ready_.notify_one();
    }
    void write(const Json& value) {
        file_ << value.dump(-1, ' ', false, Json::error_handler_t::replace) << '\n';
    }
    Json base(const char* type, std::uint64_t ts, std::uint64_t seq) const {
        return Json{{"schema_version", 1}, {"type", type}, {"capture_id", capture_},
                    {"ts_us", ts}, {"seq", seq}};
    }
    void write_loss(std::uint64_t count, std::uint64_t ts, std::uint64_t seq) {
        if (!count) { return; }
        auto out = base("loss", ts, seq);
        out["count"] = count;
        out["reason"] = "producer_contention_or_buffer_full";
        out["invalidate_open_intervals"] = true;
        write(out);
    }
    void serialize(const Event& event) {
        write_loss(event.lost_before, event.ts, event.seq - 1);
        const char* type = "counters";
        switch (event.kind) {
        case Kind::EngineStart: type = "engine_start"; break;
        case Kind::EngineEnd: type = "engine_end"; break;
        case Kind::State: type = "request_state"; break;
        case Kind::Begin: type = "step_begin"; break;
        case Kind::End: type = "step_end"; break;
        case Kind::Counters: break;
        }
        Json out = base(type, event.ts, event.seq);
        out["engine_id"] = "e" + std::to_string(event.engine);
        switch (event.kind) {
        case Kind::EngineStart:
            out["family"] = event.labels[0].text();
            out["max_concurrency"] = event.counts[0];
            break;
        case Kind::EngineEnd: break;
        case Kind::State:
            out["request_id"] = identity(event.engine, event.request);
            out["state"] = state_name(event.state);
            out["lane"] = event.lane;
            out["external_id"] = event.labels[0].text();
            out["agent_id"] = event.labels[1].text();
            out["session_id"] = event.labels[2].text();
            out["parent_agent_id"] = event.labels[3].text();
            out["labels_truncated"] = event.truncated;
            out["prompt_tokens"] = event.prompt;
            out["generated_tokens"] = event.generated;
            out["reused_tokens"] = event.reused;
            break;
        case Kind::Begin:
            out["step_id"] = identity(event.engine, event.step);
            out["phase"] = phase_name(event.phase);
            out["scope"] = scope_name(event.scope);
            out["timing"] = "host_observed";
            out["members"] = Json::array();
            for (std::size_t i = 0; i < event.member_count; ++i) {
                out["members"].push_back(Json{{"request_id", identity(event.engine, event.members[i].request_id)},
                                              {"lane", event.members[i].lane}});
            }
            break;
        case Kind::End:
            out["step_id"] = identity(event.engine, event.step);
            out["success"] = event.success;
            if (event.prompt_known) { out["prompt_tokens"] = event.prompt; }
            if (event.generated_known) { out["generated_tokens"] = event.generated; }
            break;
        case Kind::Counters:
            out["waiting"] = event.counts[0];
            out["running"] = event.counts[1];
            out["prefill_ready"] = event.counts[2];
            out["decode_ready"] = event.counts[3];
            out["device_kv_tokens"] = event.kv_tokens;
            break;
        }
        write(out);
    }
    void drain() noexcept {
        try {
            auto last_flush = Clock::now();
            for (;;) {
                Event event;
                auto position = read_.load(std::memory_order_relaxed);
                if (position == written_.load(std::memory_order_acquire)) {
                    std::unique_lock lock(wake_mutex_);
                    ready_.wait_for(lock, std::chrono::milliseconds(100), [this, position] {
                        return stopping_.load(std::memory_order_acquire) ||
                               position != written_.load(std::memory_order_acquire);
                    });
                    if (position == written_.load(std::memory_order_acquire)) {
                        if (stopping_.load(std::memory_order_acquire)) { break; }
                        lock.unlock();
                        file_.flush();
                        if (!file_) { throw std::runtime_error("scheduler trace write failed"); }
                        last_flush = Clock::now();
                        continue;
                    }
                }
                event = buffer_[position % buffer_.size()];
                read_.store(position + 1, std::memory_order_release);
                space_.notify_all();
                serialize(event);
                if (Clock::now() - last_flush >= std::chrono::milliseconds(100)) {
                    file_.flush();
                    last_flush = Clock::now();
                }
                if (!file_) { throw std::runtime_error("scheduler trace write failed"); }
            }
            const auto ts = now();
            const auto remaining_loss = lost_.exchange(0);
            write_loss(remaining_loss, ts, next_seq_);
            if (remaining_loss != 0) { ++next_seq_; }
            auto end = base("capture_end", ts, next_seq_);
            end["dropped_events"] = dropped();
            end["complete"] = dropped() == 0;
            write(end);
            file_.flush();
            if (!file_) { throw std::runtime_error("scheduler trace final write failed"); }
        } catch (...) {
            failed_.store(true, std::memory_order_relaxed);
            // Failure cannot reliably be written to the failed destination; make it visible
            // on the server's stderr and stop recording. Inference continues normally.
            std::fputs("NInfer scheduler trace: writer failed; recording stopped, trace is incomplete.\n", stderr);
            space_.notify_all();
        }
    }

    const Clock::time_point started_;
    std::uint64_t wall_ = 0;
    std::string capture_;
    std::vector<Event> buffer_;
    std::ofstream file_;
    std::mutex producers_, wake_mutex_;
    std::condition_variable ready_, space_;
    alignas(64) std::atomic<std::uint64_t> written_{0};
    alignas(64) std::atomic<std::uint64_t> read_{0};
    std::atomic<bool> stopping_{false};
    std::atomic<bool> failed_{false};
    std::atomic<std::uint64_t> lost_{0}, dropped_{0}, next_engine_{1};
    std::uint64_t next_seq_ = 1;
    std::thread worker_;
};

SchedulerTrace::SchedulerTrace(const std::string& path, std::string_view family,
                               std::uint32_t max_concurrency, std::size_t capacity) {
    if (path.empty()) { return; }
    if (capacity < 2 || capacity > 65536 || max_concurrency == 0 ||
        max_concurrency > kMaximumConcurrency) {
        throw std::invalid_argument("scheduler trace bounds are invalid");
    }
    static std::mutex registry_mutex;
    static std::unordered_map<std::string, std::weak_ptr<SchedulerTraceSink>> registry;
    const std::string key = std::filesystem::weakly_canonical(std::filesystem::absolute(path)).string();
    {
        std::lock_guard lock(registry_mutex);
        if (auto found = registry.find(key); found != registry.end()) { sink_ = found->second.lock(); }
        if (!sink_) {
            sink_ = std::make_shared<SchedulerTraceSink>(key, capacity);
            registry[key] = sink_;
        }
    }
    engine_ = sink_->register_engine(family, max_concurrency);
}
SchedulerTrace::~SchedulerTrace() { if (sink_) { sink_->unregister_engine(engine_); } }
bool SchedulerTrace::healthy() const noexcept { return !sink_ || sink_->healthy(); }
std::uint64_t SchedulerTrace::dropped() const noexcept { return sink_ ? sink_->dropped() : 0; }
void SchedulerTrace::state(std::uint64_t request, TraceState state, std::int32_t lane,
                           const SchedulerTraceContext& context, std::uint32_t prompt_tokens,
                           std::uint32_t generated_tokens, std::uint32_t reused_tokens) noexcept {
    if (!sink_) { return; }
    Event event;
    event.kind = Kind::State;
    event.engine = engine_;
    event.request = request;
    event.state = state;
    event.lane = lane;
    event.prompt = prompt_tokens;
    event.generated = generated_tokens;
    event.reused = reused_tokens;
    event.truncated |= event.labels[0].set(context.request_id);
    event.truncated |= event.labels[1].set(context.agent_id);
    event.truncated |= event.labels[2].set(context.session_id);
    event.truncated |= event.labels[3].set(context.parent_agent_id);
    sink_->push(event);
}
std::uint64_t SchedulerTrace::begin(TracePhase phase, std::span<const TraceMember> members,
                                   TraceScope scope) noexcept {
    if (!sink_) { return 0; }
    Event event;
    event.kind = Kind::Begin;
    event.engine = engine_;
    event.step = next_step_.fetch_add(1, std::memory_order_relaxed);
    event.phase = phase;
    event.scope = scope;
    event.member_count = static_cast<std::uint32_t>(std::min(members.size(), event.members.size()));
    // The public scheduler contract caps membership at kMaximumConcurrency. An invalid caller
    // must not silently claim an exact truncated batch.
    if (members.size() > event.members.size()) { event.scope = TraceScope::Candidates; }
    std::copy_n(members.begin(), event.member_count, event.members.begin());
    sink_->push(event);
    return event.step;
}
void SchedulerTrace::end(std::uint64_t step, bool success,
                         std::optional<std::uint32_t> prompt_tokens,
                         std::optional<std::uint32_t> generated_tokens) noexcept {
    if (!sink_ || step == 0) { return; }
    Event event;
    event.kind = Kind::End;
    event.engine = engine_;
    event.step = step;
    event.success = success;
    event.prompt_known = prompt_tokens.has_value();
    event.generated_known = generated_tokens.has_value();
    event.prompt = prompt_tokens.value_or(0);
    event.generated = generated_tokens.value_or(0);
    sink_->push(event);
}
void SchedulerTrace::counters(std::uint32_t waiting, std::uint32_t running,
                              std::uint32_t prefill_ready, std::uint32_t decode_ready,
                              std::uint64_t device_kv_tokens) noexcept {
    if (!sink_) { return; }
    Event event;
    event.kind = Kind::Counters;
    event.engine = engine_;
    event.counts = {waiting, running, prefill_ready, decode_ready};
    event.kv_tokens = device_kv_tokens;
    sink_->push(event);
}

TraceState scheduler_trace_error_state(const std::exception_ptr& error) noexcept {
    if (error) {
        try { std::rethrow_exception(error); }
        catch (const RequestError& request_error) {
            if (request_error.kind() == RequestErrorKind::Cancelled) { return TraceState::Cancelled; }
        } catch (...) {}
    }
    return TraceState::Error;
}

void validate_scheduler_trace_destination(const std::string& trace_path,
                                           const std::filesystem::path& artifact_path) {
    if (trace_path.empty() || artifact_path.empty()) { return; }
    const auto trace = std::filesystem::weakly_canonical(std::filesystem::absolute(trace_path));
    const auto artifact = std::filesystem::weakly_canonical(std::filesystem::absolute(artifact_path));
    std::error_code error;
    const bool same_file = std::filesystem::equivalent(trace, artifact, error);
    if (trace == artifact || same_file) {
        throw std::invalid_argument("scheduler trace output must not overwrite the model artifact");
    }
}

} // namespace ninfer::runtime
