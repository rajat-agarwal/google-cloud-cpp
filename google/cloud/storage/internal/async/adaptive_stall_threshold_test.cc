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

#include "google/cloud/storage/internal/async/adaptive_stall_threshold.h"
#include "google/cloud/testing_util/fake_clock.h"
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <chrono>
#include <limits>
#include <memory>
#include <thread>
#include <vector>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN
namespace {

using ::google::cloud::testing_util::FakeSteadyClock;
using ms = std::chrono::milliseconds;
using us = std::chrono::microseconds;

TEST(AdaptiveStallThresholdTest, DisabledMultiplierStaysAtBase) {
  auto clock = std::make_shared<FakeSteadyClock>();
  AdaptiveStallThreshold threshold(ms(1000), ms(30000), /*multiplier=*/0.0,
                                   ms(5000), clock);
  for (std::size_t i = 0; i < AdaptiveStallThreshold::kWindowSize * 2; ++i) {
    threshold.RecordLatency(std::chrono::seconds(5));
  }
  EXPECT_EQ(threshold.CachedP99Micros(), -1);
  EXPECT_EQ(threshold.EffectiveTimeout(), ms(1000));
}

TEST(AdaptiveStallThresholdTest, NonFiniteMultiplierTreatedAsDisabled) {
  auto clock = std::make_shared<FakeSteadyClock>();
  AdaptiveStallThreshold nan_threshold(ms(1000), ms(30000),
                                       std::numeric_limits<double>::quiet_NaN(),
                                       ms(5000), clock);
  AdaptiveStallThreshold inf_threshold(ms(1000), ms(30000),
                                       std::numeric_limits<double>::infinity(),
                                       ms(5000), clock);
  for (std::size_t i = 0; i < AdaptiveStallThreshold::kMinSamples; ++i) {
    nan_threshold.RecordLatency(ms(500));
    inf_threshold.RecordLatency(ms(500));
  }
  EXPECT_EQ(nan_threshold.EffectiveTimeout(), ms(1000));
  EXPECT_EQ(inf_threshold.EffectiveTimeout(), ms(1000));
}

TEST(AdaptiveStallThresholdTest, StaysAtBaseBeforeMinSamples) {
  auto clock = std::make_shared<FakeSteadyClock>();
  AdaptiveStallThreshold threshold(ms(1000), ms(30000), /*multiplier=*/5.0,
                                   ms(5000), clock);

  for (std::size_t i = 0; i + 1 < AdaptiveStallThreshold::kMinSamples; ++i) {
    threshold.RecordLatency(ms(500));
    EXPECT_EQ(threshold.EffectiveTimeout(), ms(1000));
    EXPECT_EQ(threshold.CachedP99Micros(), -1);
  }

  // The kMinSamples-th sample triggers the first P99 computation:
  // 5.0 * 500ms = 2500ms.
  threshold.RecordLatency(ms(500));
  EXPECT_EQ(threshold.CachedP99Micros(), 500000);
  EXPECT_EQ(threshold.EffectiveTimeout(), ms(2500));
}

TEST(AdaptiveStallThresholdTest, RelaxesCapsAndTightensBackDown) {
  auto clock = std::make_shared<FakeSteadyClock>();
  AdaptiveStallThreshold threshold(ms(1000), ms(30000), /*multiplier=*/5.0,
                                   ms(5000), clock);

  // Healthy baseline: 60ms -> 5 * 60ms = 300ms < base(1000ms) -> 1000ms.
  for (std::size_t i = 0; i < AdaptiveStallThreshold::kWindowSize; ++i) {
    threshold.RecordLatency(ms(60));
  }
  EXPECT_EQ(threshold.EffectiveTimeout(), ms(1000));

  // Systemic slowdown: 500ms -> 5 * 500ms = 2500ms.
  for (std::size_t i = 0; i < AdaptiveStallThreshold::kWindowSize; ++i) {
    threshold.RecordLatency(ms(500));
  }
  EXPECT_EQ(threshold.EffectiveTimeout(), ms(2500));

  // Extreme slowdown: 10000ms -> 5 * 10000ms = 50000ms, capped at 30000ms.
  for (std::size_t i = 0; i < AdaptiveStallThreshold::kWindowSize; ++i) {
    threshold.RecordLatency(ms(10000));
  }
  EXPECT_EQ(threshold.EffectiveTimeout(), ms(30000));

  // Recovery back to 60ms: once the ring buffer turns over, tightens back to
  // base_timeout (1000ms).
  for (std::size_t i = 0; i < AdaptiveStallThreshold::kWindowSize; ++i) {
    threshold.RecordLatency(ms(60));
  }
  EXPECT_EQ(threshold.EffectiveTimeout(), ms(1000));
}

TEST(AdaptiveStallThresholdTest, PerCallBaseOverrideRespected) {
  auto clock = std::make_shared<FakeSteadyClock>();
  AdaptiveStallThreshold threshold(ms(1000), ms(5000), /*multiplier=*/5.0,
                                   ms(5000), clock);
  for (std::size_t i = 0; i < AdaptiveStallThreshold::kMinSamples; ++i) {
    threshold.RecordLatency(ms(500));
  }
  // 5 * 500ms = 2500ms.
  EXPECT_EQ(threshold.EffectiveTimeout(ms(1000)), ms(2500));
  // Higher per-call floor wins over 2500ms.
  EXPECT_EQ(threshold.EffectiveTimeout(ms(4000)), ms(4000));
  // Per-call floor even above max_timeout clamps ceiling to at least floor.
  EXPECT_EQ(threshold.EffectiveTimeout(ms(8000)), ms(8000));
}

TEST(AdaptiveStallThresholdTest, OverloadCooldownLifecycle) {
  auto clock = std::make_shared<FakeSteadyClock>();
  AdaptiveStallThreshold threshold(ms(1000), ms(30000), /*multiplier=*/0.0,
                                   ms(5000), clock);

  EXPECT_FALSE(threshold.IsOverloaded());
  EXPECT_EQ(threshold.OverloadRemaining(), ms(0));

  threshold.RecordBackendOverload();
  EXPECT_TRUE(threshold.IsOverloaded());
  EXPECT_EQ(threshold.OverloadRemaining(), ms(5000));

  clock->AdvanceTime(ms(3000));
  EXPECT_TRUE(threshold.IsOverloaded());
  EXPECT_EQ(threshold.OverloadRemaining(), ms(2000));

  // Another overload signal extends the window to t + 5000ms.
  threshold.RecordBackendOverload();
  EXPECT_TRUE(threshold.IsOverloaded());
  EXPECT_EQ(threshold.OverloadRemaining(), ms(5000));

  clock->AdvanceTime(ms(4999));
  EXPECT_TRUE(threshold.IsOverloaded());
  EXPECT_EQ(threshold.OverloadRemaining(), ms(1));

  clock->AdvanceTime(ms(1));
  EXPECT_FALSE(threshold.IsOverloaded());
  EXPECT_EQ(threshold.OverloadRemaining(), ms(0));
}

TEST(AdaptiveStallThresholdTest, ZeroOverloadCooldownDisablesCircuitBreaker) {
  auto clock = std::make_shared<FakeSteadyClock>();
  AdaptiveStallThreshold threshold(ms(1000), ms(30000), /*multiplier=*/0.0,
                                   ms(0), clock);
  threshold.RecordBackendOverload();
  EXPECT_FALSE(threshold.IsOverloaded());
  EXPECT_EQ(threshold.OverloadRemaining(), ms(0));
}

TEST(AdaptiveStallThresholdTest, ConcurrentAccessIsThreadSafe) {
  AdaptiveStallThreshold threshold(ms(1000), ms(30000), /*multiplier=*/5.0,
                                   ms(100));
  std::vector<std::thread> threads;
  threads.reserve(8);
  for (int t = 0; t < 8; ++t) {
    threads.emplace_back([&threshold, t] {
      for (int i = 0; i < 500; ++i) {
        threshold.RecordLatency(us(100000 + ((t + i) % 50) * 10000));
        auto const timeout = threshold.EffectiveTimeout();
        EXPECT_GE(timeout, ms(1000));
        EXPECT_LE(timeout, ms(30000));
        if (i % 100 == 0) threshold.RecordBackendOverload();
        (void)threshold.IsOverloaded();
      }
    });
  }
  for (auto& t : threads) t.join();
}

}  // namespace
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
