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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_DYNAMIC_DELAY_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_DYNAMIC_DELAY_H

#include "google/cloud/version.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

/**
 * Dynamically tracks a configurable target latency percentile using
 * Multiplicative Increase / Multiplicative Decrease (MIMD), matching
 * `google-cloud-go`'s `dynamicDelay`.
 *
 * Precomputes `increase_factor` and `decrease_factor` from `target_percentile`
 * (`p` in `(0.0, 1.0)`) such that:
 * `(increase_factor ^ (1 - p)) * (decrease_factor ^ p) = 1`.
 *
 * - On a completed read range first-byte sample `latency`:
 *   if `latency > value`, increases `value`; otherwise decreases `value`.
 * - On a stall cancellation or backend overload signal (`RESOURCE_EXHAUSTED` /
 *   stall-reopen `UNAVAILABLE`), `Increase()` / `IncreaseIfAtMost()` raises
 *   `value` immediately, avoiding survivorship/censorship bias during sudden
 *   latency cliffs.
 *
 * `Value()` reads are O(1) and lock-free.
 */
class DynamicDelay {
 public:
  using Rep = std::chrono::milliseconds::rep;

  static constexpr double kDefaultTargetPercentile = 0.99;
  static constexpr double kDefaultIncreaseRate = 15.0;
  static constexpr std::chrono::milliseconds kDefaultMaxDelay =
      std::chrono::seconds(120);
  // Hard upper bound preventing signed integer / floating-point overflow when
  // callers pass extreme durations (e.g. `std::chrono::milliseconds::max()`),
  // while still permitting explicit `max_delay` / `min_delay` above 120s.
  static constexpr std::chrono::milliseconds kHardMaxDelay =
      std::chrono::hours(1);

  explicit DynamicDelay(
      std::chrono::milliseconds min_delay,
      std::chrono::milliseconds max_delay = kDefaultMaxDelay,
      double target_percentile = kDefaultTargetPercentile,
      double increase_rate = kDefaultIncreaseRate)
      : min_delay_(ClampDelay(min_delay)),
        max_delay_((std::max)(min_delay_, ClampDelay(max_delay))),
        min_delay_ns_(static_cast<double>(min_delay_.count()) * 1e6),
        max_delay_ns_(static_cast<double>(max_delay_.count()) * 1e6),
        target_percentile_(SanitizeTargetPercentile(target_percentile)),
        increase_factor_(ComputeIncreaseFactor(increase_rate)),
        decrease_factor_(
            ComputeDecreaseFactor(increase_factor_, target_percentile_)),
        value_ns_(min_delay_ns_),
        cached_ms_(min_delay_.count()) {}

  DynamicDelay(DynamicDelay const&) = delete;
  DynamicDelay& operator=(DynamicDelay const&) = delete;

  /// Lock-free O(1) read of the current adaptive delay.
  std::chrono::milliseconds Value() const {
    return std::chrono::milliseconds(
        cached_ms_.load(std::memory_order_relaxed));
  }

  /// Lock-free O(1) read respecting a per-call floor override.
  std::chrono::milliseconds Value(
      std::chrono::milliseconds min_override) const {
    auto const current = Value();
    return (std::max)(min_override, current);
  }

  /// Notes that an operation exceeded the current delay (e.g., backend
  /// overload signal).
  void Increase() {
    std::lock_guard<std::mutex> lk(mu_);
    IncreaseLocked();
  }

  /**
   * Increases the adaptive delay only if the current value is still at or below
   * @p observed_delay.
   *
   * This provides clock-free coalescing for correlated stall bursts: if many
   * streams armed against the same bucket threshold stall simultaneously during
   * a single blip, they apply a single multiplicative step rather than
   * multiplying the delay by `increase_factor^N`. Sequential stalls armed
   * against the updated threshold still increase normally.
   */
  void IncreaseIfAtMost(std::chrono::milliseconds observed_delay) {
    std::lock_guard<std::mutex> lk(mu_);
    if (cached_ms_.load(std::memory_order_relaxed) <= observed_delay.count()) {
      IncreaseLocked();
    }
  }

  /// Updates the adaptive delay from an observed per-range latency sample.
  void Update(std::chrono::nanoseconds latency) {
    if (latency < std::chrono::nanoseconds::zero()) return;
    auto const sample_ns = static_cast<double>(latency.count());
    std::lock_guard<std::mutex> lk(mu_);
    if (sample_ns > value_ns_) {
      IncreaseLocked();
    } else {
      DecreaseLocked();
    }
  }

  double target_percentile() const { return target_percentile_; }
  double increase_factor() const { return increase_factor_; }
  double decrease_factor() const { return decrease_factor_; }
  std::chrono::milliseconds min_delay() const { return min_delay_; }
  std::chrono::milliseconds max_delay() const { return max_delay_; }

 private:
  static std::chrono::milliseconds ClampDelay(std::chrono::milliseconds d) {
    if (d < std::chrono::milliseconds(1)) return std::chrono::milliseconds(1);
    if (d > kHardMaxDelay) return kHardMaxDelay;
    return d;
  }

  static double SanitizeTargetPercentile(double target_percentile) {
    if (!std::isfinite(target_percentile) || target_percentile <= 0.0 ||
        target_percentile >= 1.0) {
      return kDefaultTargetPercentile;
    }
    return target_percentile;
  }

  static double ComputeIncreaseFactor(double increase_rate) {
    if (!std::isfinite(increase_rate) || increase_rate <= 0.0) {
      increase_rate = kDefaultIncreaseRate;
    }
    double const factor = std::exp(std::log(2.0) / increase_rate);
    if (!std::isfinite(factor)) {
      return std::exp(std::log(2.0) / kDefaultIncreaseRate);
    }
    return (std::max)(1.001, factor);
  }

  static double ComputeDecreaseFactor(double increase_factor,
                                      double target_percentile) {
    // Clamp strictly below 1.0 (while preserving exact equilibrium up to P99.9+
    // where exp(-ln(increase_factor) * (1 - p) / p) ~= 0.999954).
    double const factor = std::exp(-std::log(increase_factor) *
                                   (1.0 - target_percentile) /
                                   target_percentile);
    return (std::min)(0.999999, factor);
  }

  void IncreaseLocked() {
    value_ns_ = (std::min)(max_delay_ns_, value_ns_ * increase_factor_);
    PublishLocked();
  }

  void DecreaseLocked() {
    value_ns_ = (std::max)(min_delay_ns_, value_ns_ * decrease_factor_);
    PublishLocked();
  }

  void PublishLocked() {
    auto const rounded_ms =
        static_cast<Rep>(std::llround(value_ns_ / 1000000.0));
    auto const clamped_ms =
        (std::clamp)(rounded_ms, min_delay_.count(), max_delay_.count());
    cached_ms_.store(clamped_ms, std::memory_order_relaxed);
  }

  std::chrono::milliseconds const min_delay_;
  std::chrono::milliseconds const max_delay_;
  double const min_delay_ns_;
  double const max_delay_ns_;
  double const target_percentile_;
  double const increase_factor_;
  double const decrease_factor_;

  mutable std::mutex mu_;
  double value_ns_;
  std::atomic<Rep> cached_ms_;
};

/**
 * Manages per-bucket `DynamicDelay` instances on an `AsyncConnectionImpl`, so
 * slow objects or latency spikes in one bucket do not distort stall thresholds
 * for other buckets.
 *
 * Tracks up to `kMaxTrackedBuckets` distinct buckets without eviction. Any
 * additional buckets beyond that cap share a single bounded `overflow_delay_`
 * instance, capping memory growth in multi-tenant clients.
 */
class BucketDelayManager {
 public:
  static constexpr std::size_t kMaxTrackedBuckets = 1024;

  explicit BucketDelayManager(
      std::chrono::milliseconds min_delay,
      std::chrono::milliseconds max_delay = DynamicDelay::kDefaultMaxDelay,
      double target_percentile = DynamicDelay::kDefaultTargetPercentile,
      double increase_rate = DynamicDelay::kDefaultIncreaseRate)
      : min_delay_(min_delay),
        max_delay_(max_delay),
        target_percentile_(target_percentile),
        increase_rate_(increase_rate),
        overflow_delay_(std::make_shared<DynamicDelay>(
            min_delay_, max_delay_, target_percentile_, increase_rate_)) {}

  BucketDelayManager(BucketDelayManager const&) = delete;
  BucketDelayManager& operator=(BucketDelayManager const&) = delete;

  /// Returns (creating if needed) the `DynamicDelay` for @p bucket.
  /// Intended to be called once at `ObjectDescriptor` open time.
  std::shared_ptr<DynamicDelay> GetDelay(std::string const& bucket) {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = delays_.find(bucket);
    if (it != delays_.end()) return it->second;
    if (delays_.size() >= kMaxTrackedBuckets) return overflow_delay_;
    auto delay = std::make_shared<DynamicDelay>(
        min_delay_, max_delay_, target_percentile_, increase_rate_);
    delays_.emplace(bucket, delay);
    return delay;
  }

  double target_percentile() const {
    return overflow_delay_->target_percentile();
  }

  std::chrono::milliseconds max_delay() const {
    return overflow_delay_->max_delay();
  }

  std::size_t TrackedBucketCount() const {
    std::lock_guard<std::mutex> lk(mu_);
    return delays_.size();
  }

 private:
  std::chrono::milliseconds const min_delay_;
  std::chrono::milliseconds const max_delay_;
  double const target_percentile_;
  double const increase_rate_;
  std::shared_ptr<DynamicDelay> overflow_delay_;

  mutable std::mutex mu_;
  std::unordered_map<std::string, std::shared_ptr<DynamicDelay>> delays_;
};

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_DYNAMIC_DELAY_H
