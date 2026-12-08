// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_ADAPTIVE_STALL_THRESHOLD_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_ADAPTIVE_STALL_THRESHOLD_H

#include "google/cloud/internal/clock.h"
#include "google/cloud/version.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <utility>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

/**
 * Tracks connection-wide active BiDi chunk latency and backend overload state
 * to adaptively scale mid-stream read stall timeouts and suppress stall
 * recoveries during backend overload.
 *
 * Hot-path reads (`EffectiveTimeout()`, `IsOverloaded()`) are O(1) and
 * lock-free. Latency recording uses a fixed-size ring buffer with lazy P99
 * recomputation and performs zero heap allocations.
 */
class AdaptiveStallThreshold {
 public:
  using Clock = google::cloud::internal::SteadyClock;

  static constexpr std::size_t kWindowSize = 256;
  static constexpr std::size_t kMinSamples = 64;
  static constexpr std::size_t kRecomputeInterval = 32;
  static constexpr std::chrono::milliseconds kDefaultOverloadCooldown{5000};

  AdaptiveStallThreshold(
      std::chrono::milliseconds base_timeout,
      std::chrono::milliseconds max_timeout, double multiplier,
      std::chrono::milliseconds overload_cooldown = kDefaultOverloadCooldown,
      std::shared_ptr<Clock const> clock = std::make_shared<Clock>())
      : clock_(clock ? std::move(clock) : std::make_shared<Clock>()),
        epoch_(clock_->Now()),
        base_timeout_(
            (std::max)(std::chrono::milliseconds::zero(), base_timeout)),
        max_timeout_((std::max)(base_timeout_, max_timeout)),
        multiplier_(std::isfinite(multiplier) && multiplier > 0.0 ? multiplier
                                                                  : 0.0),
        overload_cooldown_(
            (std::max)(std::chrono::milliseconds::zero(), overload_cooldown)) {}

  ~AdaptiveStallThreshold() = default;

  AdaptiveStallThreshold(AdaptiveStallThreshold const&) = delete;
  AdaptiveStallThreshold& operator=(AdaptiveStallThreshold const&) = delete;
  AdaptiveStallThreshold(AdaptiveStallThreshold&&) = delete;
  AdaptiveStallThreshold& operator=(AdaptiveStallThreshold&&) = delete;

  /// Records a completed active-stream chunk inter-arrival or TTFB latency.
  void RecordLatency(std::chrono::microseconds latency) {
    if (multiplier_ <= 0.0) return;
    std::int64_t const us = (std::max)(std::int64_t{0}, latency.count());

    std::lock_guard<std::mutex> lock(mu_);
    samples_[write_idx_] = us;
    write_idx_ = (write_idx_ + 1) % kWindowSize;
    if (sample_count_ < kWindowSize) ++sample_count_;
    ++samples_since_recompute_;

    if (sample_count_ < kMinSamples) return;
    if (has_p99_ && samples_since_recompute_ < kRecomputeInterval) return;

    std::array<std::int64_t, kWindowSize> buf;
    std::copy_n(samples_.begin(), sample_count_, buf.begin());
    // Nearest-rank P99 index: ceil(0.99 * N) - 1, clamped to [0, N - 1].
    std::size_t const p99_idx =
        (std::min)(sample_count_ - 1, ((99 * sample_count_ + 99) / 100) - 1);
    std::nth_element(buf.begin(), buf.begin() + p99_idx,
                     buf.begin() + sample_count_);
    cached_p99_us_.store(buf[p99_idx], std::memory_order_relaxed);
    has_p99_ = true;
    samples_since_recompute_ = 0;
  }

  /// Returns the current effective stall timeout using the configured
  /// `base_timeout`.
  std::chrono::milliseconds EffectiveTimeout() const {
    return EffectiveTimeout(base_timeout_);
  }

  /// Returns the current effective stall timeout with a per-call base floor.
  std::chrono::milliseconds EffectiveTimeout(
      std::chrono::milliseconds base_override) const {
    std::chrono::milliseconds const base =
        (std::max)(std::chrono::milliseconds::zero(), base_override);
    if (multiplier_ <= 0.0) return base;
    std::int64_t const p99_us = cached_p99_us_.load(std::memory_order_relaxed);
    if (p99_us < 0) return base;

    std::chrono::milliseconds const ceiling = (std::max)(base, max_timeout_);
    double const scaled_ms =
        (static_cast<double>(p99_us) / 1000.0) * multiplier_;
    if (scaled_ms >= static_cast<double>(ceiling.count())) {
      return ceiling;
    }
    if (scaled_ms <= static_cast<double>(base.count())) {
      return base;
    }
    return std::chrono::milliseconds(static_cast<std::int64_t>(scaled_ms));
  }

  /// Returns the latest observed P99 latency in microseconds, or -1 if fewer
  /// than `kMinSamples` have been recorded.
  std::int64_t CachedP99Micros() const {
    return cached_p99_us_.load(std::memory_order_relaxed);
  }

  /// Records a backend overload signal (e.g. `RESOURCE_EXHAUSTED`, or
  /// `UNAVAILABLE` during a stall-recovery re-open), extending the overload
  /// cooldown window across all streams on the connection.
  void RecordBackendOverload() {
    if (overload_cooldown_ <= std::chrono::milliseconds::zero()) return;
    std::int64_t const now_ns = NowOffsetNanos();
    std::int64_t const target_ns =
        now_ns +
        std::chrono::duration_cast<std::chrono::nanoseconds>(overload_cooldown_)
            .count();
    std::int64_t prev = overload_until_ns_.load(std::memory_order_relaxed);
    while (prev < target_ns &&
           !overload_until_ns_.compare_exchange_weak(
               prev, target_ns, std::memory_order_relaxed)) {
    }
  }

  /// Returns true while the connection is within an active backend overload
  /// cooldown window.
  bool IsOverloaded() const {
    if (overload_cooldown_ <= std::chrono::milliseconds::zero()) return false;
    std::int64_t const until_ns =
        overload_until_ns_.load(std::memory_order_relaxed);
    if (until_ns == 0) return false;
    return NowOffsetNanos() < until_ns;
  }

  /// Returns the remaining backend overload cooldown duration, or 0ms if not
  /// overloaded.
  std::chrono::milliseconds OverloadRemaining() const {
    if (overload_cooldown_ <= std::chrono::milliseconds::zero()) {
      return std::chrono::milliseconds::zero();
    }
    std::int64_t const until_ns =
        overload_until_ns_.load(std::memory_order_relaxed);
    if (until_ns == 0) return std::chrono::milliseconds::zero();
    std::int64_t const rem_ns = until_ns - NowOffsetNanos();
    if (rem_ns <= 0) return std::chrono::milliseconds::zero();
    auto const rem_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::nanoseconds(rem_ns));
    return (std::max)(std::chrono::milliseconds(1), rem_ms);
  }

  std::shared_ptr<Clock const> const& clock() const { return clock_; }

 private:
  std::int64_t NowOffsetNanos() const {
    auto const elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
        clock_->Now() - epoch_);
    return (std::max)(std::int64_t{0}, elapsed.count());
  }

  std::shared_ptr<Clock const> const clock_;
  Clock::time_point const epoch_;
  std::chrono::milliseconds const base_timeout_;
  std::chrono::milliseconds const max_timeout_;
  double const multiplier_;
  std::chrono::milliseconds const overload_cooldown_;

  std::mutex mu_;
  std::array<std::int64_t, kWindowSize> samples_{};
  std::size_t write_idx_ = 0;
  std::size_t sample_count_ = 0;
  std::size_t samples_since_recompute_ = 0;
  bool has_p99_ = false;

  std::atomic<std::int64_t> cached_p99_us_{-1};
  std::atomic<std::int64_t> overload_until_ns_{0};
};

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_ADAPTIVE_STALL_THRESHOLD_H
