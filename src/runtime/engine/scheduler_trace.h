#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace ninfer {
struct SchedulerTraceContext;
}

namespace ninfer::runtime {

enum class TraceState : std::uint8_t {
    Queued, Materializing, PrefillReady, DecodeReady, ControlReady, CaptureWait,
    KvWait, GrammarWait, TerminalPending, Completed, Cancelled, Error,
};
enum class TracePhase : std::uint8_t { Prefill, Decode, Draft, Control, Materialize };
// Exact: every listed member executed this unit. Round: the encompassing scheduler round,
// whose members can run sequentially. Candidates: eligible lanes, not a claim of execution.
enum class TraceScope : std::uint8_t { Exact, Round, Candidates };

[[nodiscard]] TraceState scheduler_trace_error_state(const std::exception_ptr& error) noexcept;
// Reject an output destination that aliases the model, including symlinks and hardlinks.
// Called by Engine before constructing a core or opening any trace output.
void validate_scheduler_trace_destination(const std::string& trace_path,
                                           const std::filesystem::path& artifact_path);

struct TraceMember {
    std::uint64_t request_id = 0;
    std::int32_t lane = -1;
};

class SchedulerTraceSink;

// All producer methods are noexcept, allocation-free and make at most eight nonblocking
// producer-lock attempts: no sleeps, yields, disk/serialization work or waits for buffer space.
// Missing records are explicitly reported as loss; bounded retries do not guarantee no loss.
// Only producers share that lock. The writer consumes the bounded ring with atomic cursors,
// so draining cannot itself make a producer lose an observation through lock contention.
// The constructor opens the file (failure is a startup error); destruction drains on shutdown.
// A path has one sink per process, so concurrently resident Engines cannot interleave bytes.
class SchedulerTrace {
public:
    static constexpr std::size_t kDefaultCapacity = 4096;
    static constexpr std::size_t kMaximumLabelBytes = 255;

    SchedulerTrace(const std::string& path, std::string_view family,
                   std::uint32_t max_concurrency, std::size_t capacity = kDefaultCapacity);
    ~SchedulerTrace();
    SchedulerTrace(const SchedulerTrace&) = delete;
    SchedulerTrace& operator=(const SchedulerTrace&) = delete;

    [[nodiscard]] bool enabled() const noexcept { return sink_ != nullptr; }
    [[nodiscard]] bool healthy() const noexcept;
    [[nodiscard]] std::uint64_t dropped() const noexcept;
    void state(std::uint64_t request, TraceState state, std::int32_t lane,
               const SchedulerTraceContext& context, std::uint32_t prompt_tokens,
               std::uint32_t generated_tokens, std::uint32_t reused_tokens = 0) noexcept;
    [[nodiscard]] std::uint64_t begin(TracePhase phase, std::span<const TraceMember> members,
                                       TraceScope scope = TraceScope::Exact) noexcept;
    void end(std::uint64_t step, bool success = true,
             std::optional<std::uint32_t> prompt_tokens = std::nullopt,
             std::optional<std::uint32_t> generated_tokens = std::nullopt) noexcept;
    void counters(std::uint32_t waiting, std::uint32_t running,
                  std::uint32_t prefill_ready, std::uint32_t decode_ready,
                  std::uint64_t device_kv_tokens = 0) noexcept;

private:
    std::shared_ptr<SchedulerTraceSink> sink_;
    std::uint64_t engine_ = 0;
    std::atomic<std::uint64_t> next_step_{1};
};

// This records a host-observed Program/round interval, not individual GPU kernel timing.
class SchedulerTraceStep {
public:
    SchedulerTraceStep(SchedulerTrace& trace, TracePhase phase,
                       std::span<const TraceMember> members,
                       TraceScope scope = TraceScope::Exact) noexcept
        : trace_(trace), step_(trace.begin(phase, members, scope)),
          exceptions_(std::uncaught_exceptions()) {}
    ~SchedulerTraceStep() { finish(); }
    SchedulerTraceStep(const SchedulerTraceStep&) = delete;
    SchedulerTraceStep& operator=(const SchedulerTraceStep&) = delete;
    void finish(std::optional<std::uint32_t> prompt_tokens = std::nullopt,
                std::optional<std::uint32_t> generated_tokens = std::nullopt) noexcept {
        if (step_ == 0) { return; }
        trace_.end(step_, std::uncaught_exceptions() == exceptions_, prompt_tokens, generated_tokens);
        step_ = 0;
    }
private:
    SchedulerTrace& trace_;
    std::uint64_t step_;
    int exceptions_;
};

} // namespace ninfer::runtime
