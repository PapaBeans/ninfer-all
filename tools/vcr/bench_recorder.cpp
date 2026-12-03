// Host-only recorder emission microbenchmark. This is not inference overhead.
// From the repository root:
// g++ -std=c++20 -O2 -pthread -Iinclude -Isrc -Ithird_party \
//   tools/vcr/bench_recorder.cpp src/runtime/engine/scheduler_trace.cpp -o bench-recorder
// ./bench-recorder [new-output.jsonl] [producer-threads: 1..16]
#include "runtime/engine/scheduler_trace.h"
#include "ninfer/request.h"

#include <algorithm>
#include <barrier>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {
using namespace ninfer;
using namespace ninfer::runtime;
using Clock = std::chrono::steady_clock;

void measure(const std::string& path, const char* label, int producers) {
    SchedulerTrace trace(path, "recorder_microbenchmark", 4);
    const SchedulerTraceContext context{.request_id = "http-example", .agent_id = "worker"};
    std::vector<std::vector<long long>> samples(producers);
    std::vector<std::thread> workers;
    std::barrier start_together(producers);
    for (int producer = 0; producer < producers; ++producer) {
        samples[producer].reserve(2048);
        workers.emplace_back([&, producer] {
            auto& times = samples[producer];
            start_together.arrive_and_wait();
            for (int burst = 0; burst < 512; ++burst) {
                for (int item = 0; item < 4; ++item) {
                    const auto start = Clock::now();
                    trace.state(producer * 2048 + burst * 4 + item + 1, TraceState::Queued,
                                -1, context, 2048, 0);
                    times.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(
                        Clock::now() - start).count());
                }
                // Both arms and every producer use the same burst and sleep cadence.
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
        });
    }
    for (auto& worker : workers) { worker.join(); }
    std::vector<long long> times;
    times.reserve(producers * 2048);
    for (const auto& values : samples) { times.insert(times.end(), values.begin(), values.end()); }
    std::sort(times.begin(), times.end());
    long long total = 0;
    for (auto time : times) { total += time; }
    std::cout << label << " events=" << times.size()
              << " producers=" << producers
              << " p50_ns=" << times[times.size() / 2]
              << " p95_ns=" << times[times.size() * 95 / 100]
              << " mean_ns=" << total / times.size()
              << " dropped=" << trace.dropped() << '\n';
}
} // namespace

int main(int argc, char** argv) {
    try {
        const auto path = argc > 1 ? std::filesystem::path(argv[1])
            : std::filesystem::temp_directory_path() /
                ("ninfer-recorder-bench-" + std::to_string(Clock::now().time_since_epoch().count()) + ".jsonl");
        if (std::filesystem::exists(path)) {
            throw std::invalid_argument("benchmark output already exists; choose a new path");
        }
        const auto producers = argc > 2 ? std::stoi(argv[2]) : 1;
        if (producers < 1 || producers > 16) {
            throw std::invalid_argument("producer threads must be 1..16");
        }
        measure("", "disabled", producers);
        measure(path.string(), "enabled_4_event_bursts_2ms_apart", producers);
        std::cout << "trace=" << path << '\n';
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
