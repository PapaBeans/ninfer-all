// CPU behavioral integration of the production Scheduler with the production trace writer.
// The small request/Program fixtures below are synthetic: this does not execute EngineCore,
// model mathematics or CUDA. Its trace is deliberately marked as a synthetic host workload.
#include "ninfer/request.h"
#include "runtime/engine/generation_budget.h"
#include "runtime/engine/scheduler.h"
#include "runtime/engine/scheduler_trace.h"

#include <nlohmann/json.hpp>

#include <array>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {
using namespace ninfer;
using namespace ninfer::runtime;
using Json = nlohmann::json;

void require(bool ok, const char* message) {
    if (!ok) { throw std::runtime_error(message); }
}

struct Output {
    std::uint32_t model_token_budget_remaining(std::uint32_t left) const { return left; }
    std::span<const TokenId> pending_control_tokens() const { return control; }
    std::vector<TokenId> control;
};

struct Request {
    using SequenceHandle = std::uint32_t;
    std::uint64_t id = 0;
    TraceState state = TraceState::Queued;
    std::optional<SequenceHandle> sequence;
    std::optional<GenerationBudget> budget;
    Output output;
    bool capture_pending = false;
    bool lease_hold = false;
    std::uint64_t remaining_service_work = 32;
    std::uint64_t backfill_epoch = 0;
    BackfillClass backfill_class = BackfillClass::None;
    std::uint32_t prompt = 0;
    std::uint32_t remaining_prompt = 0;
    std::uint32_t generated = 0;
    std::int32_t lane = -1;
    SchedulerTraceContext context;
    bool is_decode_ready() const { return state == TraceState::DecodeReady; }
    bool is_control_ready() const { return state == TraceState::ControlReady; }
};

using Scheduling = Scheduler<Request>;
using RequestPtr = std::shared_ptr<Request>;

RequestPtr request(std::uint64_t id, std::uint32_t prompt, std::uint32_t output) {
    auto value = std::make_shared<Request>();
    value->id = id;
    value->prompt = value->remaining_prompt = prompt;
    value->budget.emplace(output, FinishReason::OutputLimit);
    value->context = {.request_id = "http-" + std::to_string(id),
                      .agent_id = "agent-" + std::to_string(id),
                      .session_id = "synthetic-scheduler-test",
                      .parent_agent_id = "orchestrator"};
    return value;
}

class Harness {
public:
    explicit Harness(const std::string& path, std::uint32_t lanes = 2)
        : trace(path, "synthetic-host-scheduler-test", lanes), slots(lanes) {
        scheduler.allow_concurrent_prefill(true);
        scheduler.configure_decode_rounds(2, 4);
    }

    void mark(Request& r, TraceState state) {
        r.state = state;
        trace.state(r.id, state, r.lane, r.context, r.prompt, r.generated);
        // The workload itself is paced, like real execution. No assertion assumes real GPU time.
        std::this_thread::sleep_for(std::chrono::microseconds(200));
    }

    std::uint64_t begin(TracePhase phase, const std::vector<TraceMember>& members) {
        auto id = trace.begin(phase, members);
        Json selected = Json::array();
        for (const auto& member : members) {
            selected.push_back({{"request_id", member.request_id}, {"lane", member.lane}});
        }
        expected.push_back({{"step", id}, {"phase", phase == TracePhase::Prefill ? "prefill" :
                                                      phase == TracePhase::Decode ? "decode" :
                                                      phase == TracePhase::Control ? "control" :
                                                                                    "materialize"},
                            {"members", selected}});
        std::this_thread::sleep_for(std::chrono::microseconds(300));
        return id;
    }

    void enqueue(RequestPtr r) {
        mark(*r, TraceState::Queued);
        waiting.push_back(std::move(r));
    }

    void admit(std::uint32_t lane) {
        auto fifo = Scheduling::fifo_snapshot(waiting);
        auto r = fifo.head();
        scheduler.observe_fifo_head(r->id);
        auto grant = scheduler.grant_head(r->id, r->remaining_service_work);
        require(scheduler.validate_grant(grant), "production Scheduler refused FIFO admission");
        scheduler.commit_admission(std::move(grant));
        waiting.pop_front();
        slots[lane] = r;
        r->lane = static_cast<std::int32_t>(lane);
        r->sequence = static_cast<std::uint32_t>(r->id);
        mark(*r, TraceState::Materializing);
        auto step = begin(TracePhase::Materialize, {{r->id, r->lane}});
        trace.end(step);
        mark(*r, TraceState::PrefillReady);
        scheduler.set_prefill_lane(lane);
    }

    void run() {
        enqueue(request(1, 8, 5));
        enqueue(request(2, 4, 8));
        enqueue(request(3, 8, 3));
        auto cancelled = request(4, 8, 4);
        enqueue(cancelled);
        mark(*cancelled, TraceState::Cancelled);
        scheduler.on_waiting_removed(cancelled->id);
        waiting.pop_back();
        auto fail = request(5, 4, 2);
        enqueue(fail);

        std::uint32_t decode_run = 0;
        bool saw_batch_two = false;
        bool saw_waiting_while_full = false;
        bool saw_prefill_during_decode = false;
        bool saw_reused_lane = false;
        std::uint32_t turns = 0;
        while (!waiting.empty() || slots[0] || slots[1]) {
            require(++turns < 100, "scheduler integration workload failed to terminate");
            auto membership = scheduler.build_round_membership(slots, 2);
            bool have_decode = !membership.empty();
            if (scheduler.should_attempt_admission(!waiting.empty(), true, have_decode,
                                                    decode_run, false)) {
                for (std::uint32_t lane = 0; lane < 2 && !waiting.empty(); ++lane) {
                    if (!slots[lane]) {
                        saw_reused_lane |= waiting.front()->id >= 3;
                        admit(lane);
                    }
                }
            }
            membership = scheduler.build_round_membership(slots, 2);
            have_decode = !membership.empty();
            const auto prefill = scheduler.select_runnable_prefill_lane(2, [&](std::uint32_t lane)
                        -> std::optional<std::uint32_t> {
                return slots[lane] ? std::optional(slots[lane]->remaining_prompt) : std::nullopt;
            });
            std::uint32_t running = !!slots[0] + !!slots[1];
            std::uint32_t ready = 0;
            for (const auto& r : slots) { ready += r && r->state == TraceState::PrefillReady; }
            trace.counters(static_cast<std::uint32_t>(waiting.size()), running, ready,
                           static_cast<std::uint32_t>(membership.size));
            saw_waiting_while_full |= !waiting.empty() && running == 2;
            const auto action = scheduler.choose_execution(have_decode, prefill.has_value(),
                                                             decode_run, 4);
            if (action == Scheduling::ExecutionAction::Prefill) {
                auto r = slots[*prefill];
                saw_prefill_during_decode |= have_decode;
                auto step = begin(TracePhase::Prefill, {{r->id, r->lane}});
                std::uint32_t tokens = std::min(4U, r->remaining_prompt);
                r->remaining_prompt -= tokens;
                trace.end(step, r->id != 5, tokens);
                scheduler.record_prefill_unit(*prefill);
                decode_run = 0;
                if (r->id == 5) {
                    scheduler.clear_prefill_lane(*prefill);
                    mark(*r, TraceState::Error);
                    slots[*prefill].reset();
                } else if (r->remaining_prompt == 0) {
                    scheduler.clear_prefill_lane(*prefill);
                    mark(*r, TraceState::DecodeReady);
                }
            } else if (action == Scheduling::ExecutionAction::Decode) {
                require(!membership.empty(), "Scheduler selected an empty decode batch");
                std::vector<TraceMember> members;
                for (auto lane : membership.lane_span()) {
                    members.push_back({slots[lane]->id, static_cast<std::int32_t>(lane)});
                }
                saw_batch_two |= members.size() == 2;
                auto step = begin(TracePhase::Decode, members);
                for (auto lane : membership.lane_span()) {
                    auto& r = *slots[lane];
                    ++r.generated;
                    r.budget->commit(1);
                }
                trace.end(step, true, 0, static_cast<std::uint32_t>(members.size()));
                ++decode_run;
                for (auto lane : membership.lane_span()) {
                    auto r = slots[lane];
                    if (r->id == 2 && r->generated == 5) {
                        mark(*r, TraceState::Cancelled);
                        slots[lane].reset();
                    } else if (r->budget->remaining() == 0) {
                        mark(*r, TraceState::Completed);
                        slots[lane].reset();
                    }
                }
            } else {
                throw std::runtime_error("unexpected Scheduler idle with unfinished work");
            }
        }
        trace.counters(0, 0, 0, 0);
        require(saw_batch_two, "workload failed to exercise compact multi-lane decode");
        require(saw_waiting_while_full, "workload failed to exercise queued agents");
        require(saw_prefill_during_decode, "workload failed to exercise prefill/decode interleaving");
        require(saw_reused_lane, "workload failed to exercise lane reuse");
        require(!scheduler.has_prefill_lane(), "terminal requests retained prefill ownership");
        require(trace.healthy() && trace.dropped() == 0, "paced integration trace lost events");
    }

    void membership_boundaries() {
        std::array<RequestPtr, 4> rows;
        for (std::uint32_t lane = 0; lane < rows.size(); ++lane) {
            rows[lane] = request(10 + lane, 8, 4);
            rows[lane]->sequence = 10 + lane;
            rows[lane]->state = TraceState::DecodeReady;
        }
        rows[0]->capture_pending = true;
        rows[1]->lease_hold = true;
        rows[2]->state = TraceState::ControlReady;
        rows[2]->output.control = {31, 32};
        auto round = scheduler.build_round_membership(rows, 4);
        require(round.size == 1 && round.lanes[0] == 3 && round.sequences[0] == 13,
                "capture, KV hold or control request incorrectly participated in decode");
        auto control = scheduler.build_control_membership(rows, 4);
        require(control.size == 1 && control.lanes[0] == 2 && control.tokens.size() == 2,
                "control membership did not preserve the forced-token row");
        rows[3]->budget->commit(4);
        bool rejected = false;
        try { (void)scheduler.build_round_membership(rows, 4); }
        catch (const std::logic_error&) { rejected = true; }
        require(rejected, "decode accepted a request with exhausted token budget");
    }

    Json run_load(std::uint32_t lanes) {
        const auto count = lanes * 3 + 1;
        for (std::uint32_t id = 1; id <= count; ++id) {
            enqueue(request(id, (id % 3 + 1) * 4, lanes * 8 + 6 + id % 4));
        }
        std::uint32_t decode_run = 0, turns = 0, finished = 0, largest_batch = 0;
        bool contended = false, reused = false, interleaved = false;
        std::vector<std::uint32_t> admissions(lanes);
        while (!waiting.empty() || std::any_of(slots.begin(), slots.end(),
                                              [](const auto& r) { return bool(r); })) {
            require(++turns < count * (lanes * 8 + 32), "load scenario did not terminate");
            auto membership = scheduler.build_round_membership(slots, lanes);
            if (scheduler.should_attempt_admission(!waiting.empty(), true, !membership.empty(),
                                                   decode_run, false)) {
                for (std::uint32_t lane = 0; lane < lanes && !waiting.empty(); ++lane) {
                    if (!slots[lane]) { admit(lane); reused |= ++admissions[lane] > 1; }
                }
            }
            membership = scheduler.build_round_membership(slots, lanes);
            // Independent eligibility oracle: compare the production selection with the
            // fixture's request facts before any selected membership is sent to the recorder.
            std::vector<std::uint32_t> eligible;
            std::uint32_t running = 0, prefilling = 0;
            for (std::uint32_t lane = 0; lane < lanes; ++lane) {
                const auto& r = slots[lane];
                if (!r) { continue; }
                ++running;
                require(r->lane == static_cast<std::int32_t>(lane), "load lane ownership changed");
                prefilling += r->remaining_prompt != 0;
                if (r->remaining_prompt == 0 && r->budget->remaining() != 0 &&
                    !r->capture_pending && !r->lease_hold && r->output.control.empty()) {
                    eligible.push_back(lane);
                }
            }
            require(eligible.size() == membership.size &&
                    std::equal(eligible.begin(), eligible.end(), membership.lane_span().begin()),
                    "production decode membership disagrees with independent request facts");
            trace.counters(static_cast<std::uint32_t>(waiting.size()), running, prefilling,
                           static_cast<std::uint32_t>(membership.size));
            contended |= !waiting.empty() && running == lanes;
            const auto prefill = scheduler.select_runnable_prefill_lane(lanes, [&](std::uint32_t lane)
                    -> std::optional<std::uint32_t> {
                if (!slots[lane] || slots[lane]->remaining_prompt == 0) { return std::nullopt; }
                return slots[lane]->remaining_prompt;
            });
            const auto action = scheduler.choose_execution(!membership.empty(), prefill.has_value(),
                                                          decode_run, 4);
            if (action == Scheduling::ExecutionAction::Prefill) {
                require(prefill.has_value(), "load prefill lacks an owner");
                auto r = slots[*prefill];
                require(r && r->state == TraceState::PrefillReady && r->remaining_prompt != 0,
                        "production prefill selected a non-prefill request");
                interleaved |= !membership.empty();
                auto step = begin(TracePhase::Prefill, {{r->id, r->lane}});
                const auto tokens = std::min(4U, r->remaining_prompt);
                r->remaining_prompt -= tokens;
                trace.end(step, true, tokens);
                scheduler.record_prefill_unit(*prefill);
                decode_run = 0;
                if (r->remaining_prompt == 0) {
                    scheduler.clear_prefill_lane(*prefill);
                    mark(*r, TraceState::DecodeReady);
                }
            } else if (action == Scheduling::ExecutionAction::Decode) {
                require(!eligible.empty(), "load selected decode with no eligible requests");
                std::vector<TraceMember> members;
                for (auto lane : membership.lane_span()) {
                    require(membership.sequences[members.size()] == *slots[lane]->sequence,
                            "load decode selected the wrong sequence");
                    members.push_back({slots[lane]->id, static_cast<std::int32_t>(lane)});
                }
                largest_batch = std::max(largest_batch, static_cast<std::uint32_t>(members.size()));
                auto step = begin(TracePhase::Decode, members);
                for (auto lane : membership.lane_span()) {
                    ++slots[lane]->generated;
                    slots[lane]->budget->commit(1);
                }
                trace.end(step, true, 0, static_cast<std::uint32_t>(members.size()));
                ++decode_run;
                for (auto lane : membership.lane_span()) {
                    auto r = slots[lane];
                    if (r->budget->remaining() == 0) {
                        mark(*r, TraceState::Completed);
                        ++finished;
                        slots[lane].reset();
                    }
                }
            } else { throw std::runtime_error("load scenario stalled with unfinished work"); }
        }
        trace.counters(0, 0, 0, 0);
        require(finished == count && contended && reused && !scheduler.has_prefill_lane(),
                "load scenario missed completion, queue contention or lane reuse");
        require(largest_batch == lanes, "load scenario did not exercise a full-width decode batch");
        require(lanes == 1 || interleaved, "load scenario did not interleave prefill and decode");
        require(trace.healthy() && trace.dropped() == 0, "load scenario recording lost observations");
        return Json{{"lanes", lanes}, {"requests", count}, {"steps", expected.size()},
                    {"largest_decode_batch", largest_batch}, {"queue_contention", contended},
                    {"lane_reuse", reused}, {"prefill_decode_interleaving", interleaved}};
    }

    SchedulerTrace trace;
    Scheduling scheduler;
    std::vector<RequestPtr> slots;
    std::deque<RequestPtr> waiting;
    Json expected = Json::array();
};
} // namespace

int main(int argc, char** argv) {
    try {
        const std::string path = argc > 1 ? argv[1] : "scheduler-integration.jsonl";
        Json expected;
        {
            Harness harness(path);
            harness.membership_boundaries();
            harness.run();
            expected = std::move(harness.expected);
        }
        std::ofstream output(path + ".expected.json");
        output << Json{{"scope", "production Scheduler with synthetic requests; no EngineCore or GPU"},
                       {"steps", expected}}.dump(2) << '\n';
        require(output.good(), "could not write independent scheduler membership observations");
        Json scenarios = Json::array();
        for (auto lanes : {1U, 2U, 4U, 8U, 16U, 64U}) {
            const auto scenario_path = path + ".lanes-" + std::to_string(lanes) + ".jsonl";
            // These are dedicated fixture outputs, regenerated by this test invocation.
            std::filesystem::remove(scenario_path);
            Json steps, summary;
            {
                Harness harness(scenario_path, lanes);
                summary = harness.run_load(lanes);
                steps = std::move(harness.expected);
            }
            std::ofstream scenario_output(scenario_path + ".expected.json");
            scenario_output << Json{{"scope", "production Scheduler load simulation; no EngineCore or GPU"},
                                    {"scenario", summary}, {"steps", steps}}.dump(2) << '\n';
            require(scenario_output.good(), "could not write load scenario expectations");
            scenarios.push_back(summary);
        }
        std::ofstream matrix(path + ".matrix.json");
        matrix << Json{{"synthetic", true}, {"scenarios", scenarios}}.dump(2) << '\n';
        require(matrix.good(), "could not write Scheduler load scenario summary");
        std::cout << "ok: production Scheduler admission, interleaving, batch membership, lane reuse, "
                     "wait exclusion, cancellation and trace capture; 1/2/4/8/16/64-lane load matrix; "
                     "synthetic execution only\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "scheduler trace integration: " << error.what() << '\n';
        return 1;
    }
}
