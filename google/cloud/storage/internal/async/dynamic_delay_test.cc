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

#include "google/cloud/storage/internal/async/dynamic_delay.h"
#include <gmock/gmock.h>
#include <chrono>
#include <cmath>
#include <limits>
#include <string>
#include <thread>
#include <vector>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN
namespace {

using ms = std::chrono::milliseconds;

TEST(DynamicDelayTest, DefaultsAndInvalidParamsClamped) {
  auto const nan = std::numeric_limits<double>::quiet_NaN();
  DynamicDelay d_nan(ms(0), ms(0), nan, nan);
  EXPECT_EQ(d_nan.min_delay(), ms(1));
  EXPECT_EQ(d_nan.max_delay(), ms(1));
  EXPECT_EQ(d_nan.Value(), ms(1));
  EXPECT_DOUBLE_EQ(d_nan.target_percentile(),
                   DynamicDelay::kDefaultTargetPercentile);
  EXPECT_GT(d_nan.increase_factor(), 1.0);
  EXPECT_LT(d_nan.decrease_factor(), 1.0);

  DynamicDelay d_bad(ms(500), ms(100), 1.5, -3.0);
  EXPECT_EQ(d_bad.min_delay(), ms(500));
  EXPECT_EQ(d_bad.max_delay(), ms(500));
  EXPECT_EQ(d_bad.Value(), ms(500));
  EXPECT_DOUBLE_EQ(d_bad.target_percentile(),
                   DynamicDelay::kDefaultTargetPercentile);

  DynamicDelay d_zero_pct(ms(1000), ms(10000), 0.0, 0.0);
  DynamicDelay d_defaults(ms(1000), ms(10000));
  EXPECT_DOUBLE_EQ(d_zero_pct.increase_factor(), d_defaults.increase_factor());
  EXPECT_DOUBLE_EQ(d_zero_pct.decrease_factor(), d_defaults.decrease_factor());

  // Extreme durations and tiny positive increase_rate must clamp safely without
  // integer or floating-point overflow, while explicit >120s delays up to
  // kHardMaxDelay are respected.
  DynamicDelay d_huge((ms::max)(), (ms::max)(), 0.99, 1e-10);
  EXPECT_EQ(d_huge.min_delay(), DynamicDelay::kHardMaxDelay);
  EXPECT_EQ(d_huge.max_delay(), DynamicDelay::kHardMaxDelay);
  EXPECT_EQ(d_huge.Value(), DynamicDelay::kHardMaxDelay);
  EXPECT_TRUE(std::isfinite(d_huge.increase_factor()));
  EXPECT_DOUBLE_EQ(d_huge.increase_factor(), d_defaults.increase_factor());

  DynamicDelay d_default_max(ms(1000));
  EXPECT_EQ(d_default_max.max_delay(), std::chrono::seconds(120));
  DynamicDelay d_custom_max(ms(1000), std::chrono::seconds(300));
  EXPECT_EQ(d_custom_max.max_delay(), std::chrono::seconds(300));
}

TEST(DynamicDelayTest, IncreaseDoublesAfterIncreaseRateCalls) {
  DynamicDelay delay(ms(1000), ms(10000));
  EXPECT_EQ(delay.Value(), ms(1000));

  for (int i = 0; i < 15; ++i) {
    delay.Increase();
  }
  EXPECT_EQ(delay.Value(), ms(2000));

  // Verify clamping at max_delay.
  for (int i = 0; i < 500; ++i) {
    delay.Increase();
  }
  EXPECT_EQ(delay.Value(), ms(10000));

  // Verify Value(min_override) respects floor override.
  EXPECT_EQ(delay.Value(ms(15000)), ms(15000));
  EXPECT_EQ(delay.Value(ms(500)), ms(10000));
}

TEST(DynamicDelayTest, IncreaseIfAtMostCoalescesCorrelatedBursts) {
  DynamicDelay delay(ms(1000), ms(60000));
  auto const initial = delay.Value();
  ASSERT_EQ(initial, ms(1000));

  // Simulate 100 streams stalling simultaneously against the same 1000ms value.
  for (int i = 0; i < 100; ++i) {
    delay.IncreaseIfAtMost(initial);
  }
  auto const after_one_burst = delay.Value();
  // Exactly one multiplicative step (~1047ms), NOT 100 steps!
  EXPECT_GT(after_one_burst, ms(1000));
  EXPECT_LT(after_one_burst, ms(1060));

  // Sequential stalls armed against the updated value still double in 15 steps.
  for (int i = 1; i < 15; ++i) {
    delay.IncreaseIfAtMost(delay.Value());
  }
  EXPECT_EQ(delay.Value(), ms(2000));
}

TEST(DynamicDelayTest, ConfigurableTargetPercentilesEquilibrium) {
  struct Case {
    double percentile;
    int fast_per_slow;
  };
  // Verify exact MIMD equilibrium across P90, P95, P99, and P99.9.
  for (auto const& c : std::vector<Case>{
           {0.90, 9}, {0.95, 19}, {0.99, 99}, {0.999, 999}}) {
    DynamicDelay delay(ms(100), ms(60000), c.percentile);
    EXPECT_DOUBLE_EQ(delay.target_percentile(), c.percentile);

    // Push delay up to ~2000ms so decrease has room to move.
    for (int i = 0; i < 65; ++i) delay.Increase();
    auto const initial = delay.Value();
    ASSERT_GE(initial, ms(1900));

    // Feed exact (1 - p) slow + p fast samples per round.
    for (int round = 0; round < 20; ++round) {
      delay.Update(ms(10000));
      for (int j = 0; j < c.fast_per_slow; ++j) {
        delay.Update(ms(50));
      }
    }
    auto const after = delay.Value();
    EXPECT_NEAR(static_cast<double>(after.count()),
                static_cast<double>(initial.count()),
                static_cast<double>(initial.count()) * 0.05)
        << "percentile=" << c.percentile;
  }

  // Verify negative durations are ignored and steady fast samples decay to min.
  DynamicDelay delay(ms(100), ms(60000), 0.95);
  for (int i = 0; i < 15; ++i) delay.Increase();
  auto const before_neg = delay.Value();
  delay.Update(std::chrono::nanoseconds(-100));
  EXPECT_EQ(delay.Value(), before_neg);

  for (int i = 0; i < 5000; ++i) {
    delay.Update(ms(10));
  }
  EXPECT_EQ(delay.Value(), ms(100));
}

TEST(DynamicDelayTest, BucketDelayManagerIsolatesBucketsAndPropagatesPercentile) {
  BucketDelayManager mgr(ms(1000), ms(30000), 0.95);
  EXPECT_DOUBLE_EQ(mgr.target_percentile(), 0.95);
  EXPECT_EQ(mgr.max_delay(), ms(30000));

  auto b1 = mgr.GetDelay("projects/_/buckets/bucket-1");
  auto b1_again = mgr.GetDelay("projects/_/buckets/bucket-1");
  auto b2 = mgr.GetDelay("projects/_/buckets/bucket-2");

  EXPECT_EQ(b1, b1_again);
  EXPECT_NE(b1, b2);
  EXPECT_DOUBLE_EQ(b1->target_percentile(), 0.95);
  EXPECT_DOUBLE_EQ(b2->target_percentile(), 0.95);

  for (int i = 0; i < 15; ++i) b1->Increase();
  EXPECT_EQ(b1->Value(), ms(2000));
  EXPECT_EQ(b2->Value(), ms(1000));

  // Exceed kMaxTrackedBuckets and verify overflow fallback is bounded.
  for (std::size_t i = 0; i < BucketDelayManager::kMaxTrackedBuckets + 10;
       ++i) {
    auto d = mgr.GetDelay("projects/_/buckets/b-" + std::to_string(i));
    ASSERT_NE(d, nullptr);
  }
  EXPECT_EQ(mgr.TrackedBucketCount(), BucketDelayManager::kMaxTrackedBuckets);

  auto overflow1 = mgr.GetDelay("projects/_/buckets/overflow-1");
  auto overflow2 = mgr.GetDelay("projects/_/buckets/overflow-2");
  EXPECT_EQ(overflow1, overflow2);
  EXPECT_DOUBLE_EQ(overflow1->target_percentile(), 0.95);
}

TEST(DynamicDelayTest, ConcurrentAccessIsThreadSafe) {
  BucketDelayManager mgr(ms(500), ms(30000), 0.99);
  std::vector<std::thread> threads;
  threads.reserve(8);
  for (int t = 0; t < 8; ++t) {
    threads.emplace_back([&mgr, t] {
      auto delay = mgr.GetDelay("bucket-" + std::to_string(t % 3));
      for (int i = 0; i < 500; ++i) {
        if (i % 50 == 0) {
          delay->Increase();
        } else if (i % 25 == 0) {
          delay->IncreaseIfAtMost(delay->Value());
        } else {
          delay->Update(ms((i % 20 == 0) ? 2000 : 20));
        }
        auto v = delay->Value();
        EXPECT_GE(v, ms(500));
        EXPECT_LE(v, ms(30000));
      }
    });
  }
  for (auto& th : threads) th.join();
}

}  // namespace
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
