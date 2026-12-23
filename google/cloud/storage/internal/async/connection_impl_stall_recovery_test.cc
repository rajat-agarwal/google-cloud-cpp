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

#include "google/cloud/mocks/mock_async_streaming_read_write_rpc.h"
#include "google/cloud/storage/async/options.h"
#include "google/cloud/storage/async/resume_policy.h"
#include "google/cloud/storage/async/retry_policy.h"
#include "google/cloud/storage/internal/async/connection_impl.h"
#include "google/cloud/storage/internal/async/default_options.h"
#include "google/cloud/storage/options.h"
#include "google/cloud/storage/testing/mock_storage_stub.h"
#include "google/cloud/grpc_options.h"
#include "google/cloud/internal/make_status.h"
#include "google/cloud/testing_util/async_sequencer.h"
#include "google/cloud/testing_util/fake_clock.h"
#include "google/cloud/testing_util/mock_completion_queue_impl.h"
#include "google/cloud/testing_util/status_matchers.h"
#include <gmock/gmock.h>
#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN
namespace {

using ::google::cloud::testing_util::AsyncSequencer;
using ::google::cloud::testing_util::FakeSteadyClock;
using ::google::cloud::testing_util::IsOk;
using ::google::cloud::testing_util::MockCompletionQueueImpl;
using ::testing::AtMost;
using ::testing::Gt;
using ::testing::NotNull;
using ::testing::VariantWith;
using ms = std::chrono::milliseconds;
using StallConfig = storage_experimental::ActiveReadStallTimeoutConfig;

using BidiReadStream = google::cloud::AsyncStreamingReadWriteRpc<
    google::storage::v2::BidiReadObjectRequest,
    google::storage::v2::BidiReadObjectResponse>;
using MockStream = google::cloud::mocks::MockAsyncStreamingReadWriteRpc<
    google::storage::v2::BidiReadObjectRequest,
    google::storage::v2::BidiReadObjectResponse>;

Options TestOptions(Options options = {}) {
  options = internal::MergeOptions(
      std::move(options),
      Options{}
          .set<GrpcNumChannelsOption>(1)
          .set<storage::EnableMultiStreamOptimizationOption>(false)
          .set<storage::DownloadChecksumValidationOption>(
              storage::ChecksumAlgorithm::kNone)
          .set<storage::DownloadStallTimeoutOption>(std::chrono::seconds(0))
          .set<storage::ResumePolicyOption>(
              storage::LimitedErrorCountResumePolicy(0))
          .set<storage::AsyncRetryPolicyOption>(
              storage::LimitedErrorCountAsyncRetryPolicy(2).clone())
          .set<storage::BackoffPolicyOption>(
              storage::ExponentialBackoffPolicy(ms(1), ms(2), 2.0).clone()));
  return DefaultOptionsAsync(std::move(options));
}

google::storage::v2::BidiReadObjectSpec MakeSpec(std::string bucket,
                                                 std::string object) {
  google::storage::v2::BidiReadObjectSpec spec;
  spec.set_bucket(std::move(bucket));
  spec.set_object(std::move(object));
  return spec;
}

google::storage::v2::BidiReadObjectResponse MakeInitialResponse(
    std::string const& bucket, std::string const& object) {
  google::storage::v2::BidiReadObjectResponse r;
  r.mutable_metadata()->set_bucket(bucket);
  r.mutable_metadata()->set_name(object);
  r.mutable_metadata()->set_generation(1);
  r.mutable_read_handle()->set_handle("handle-1");
  return r;
}

google::storage::v2::BidiReadObjectResponse MakeChunkResponse(
    std::int64_t read_id, std::int64_t offset, std::string data,
    bool range_end) {
  google::storage::v2::BidiReadObjectResponse r;
  auto* dr = r.add_object_data_ranges();
  dr->mutable_read_range()->set_read_id(read_id);
  dr->mutable_read_range()->set_read_offset(offset);
  dr->mutable_read_range()->set_read_length(
      static_cast<std::int64_t>(data.size()));
  dr->mutable_checksummed_data()->set_content(std::move(data));
  dr->set_range_end(range_end);
  return r;
}

std::unique_ptr<BidiReadStream> MakeSequencedOpenStream(
    AsyncSequencer<bool>& sequencer, std::string bucket,
    std::string read_name) {
  auto stream = std::make_unique<MockStream>();
  EXPECT_CALL(*stream, Start).WillOnce([] { return make_ready_future(true); });
  EXPECT_CALL(*stream, Write)
      .WillRepeatedly([](google::storage::v2::BidiReadObjectRequest const&,
                         grpc::WriteOptions) {
        return make_ready_future(true);
      });
  EXPECT_CALL(*stream, Read)
      .WillOnce([bucket = std::move(bucket)] {
        return make_ready_future(
            std::make_optional(MakeInitialResponse(bucket, "obj")));
      })
      .WillOnce([&sequencer, read_name = std::move(read_name)] {
        return sequencer.PushBack(read_name).then([](auto) {
          return std::optional<google::storage::v2::BidiReadObjectResponse>{};
        });
      });
  EXPECT_CALL(*stream, Cancel).Times(AtMost(1));
  EXPECT_CALL(*stream, Finish).WillRepeatedly([] {
    return make_ready_future(Status{});
  });
  return std::unique_ptr<BidiReadStream>(std::move(stream));
}

TEST(ConnectionStallRecoveryWiringTest,
     DefaultConfigAndPerCallOverridesGating) {
  StallConfig def;
  EXPECT_EQ(def.min_timeout, ms(250));
  EXPECT_DOUBLE_EQ(def.target_percentile, 0.99);
  EXPECT_EQ(def, (StallConfig{ms(250), 0.99}));
  EXPECT_NE(def, (StallConfig{ms(1000), 0.95}));

  auto clock = std::make_shared<FakeSteadyClock>();

  // 1. Client explicitly disabled (min_timeout=0ms) -> per-call opt-in is a
  //    no-op (0 timers).
  {
    AsyncSequencer<bool> seq;
    auto stub = std::make_shared<storage::testing::MockStorageStub>();
    EXPECT_CALL(*stub, AsyncBidiReadObject)
        .WillOnce([&](CompletionQueue const&,
                      std::shared_ptr<grpc::ClientContext> const&,
                      google::cloud::internal::ImmutableOptions const&) {
          return MakeSequencedOpenStream(seq, "projects/_/buckets/b1", "R1");
        });
    auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
    EXPECT_CALL(*mock_cq, MakeRelativeTimer).Times(0);

    auto conn = std::make_shared<AsyncConnectionImpl>(
        CompletionQueue(mock_cq), std::shared_ptr<GrpcChannelRefresh>(), stub,
        TestOptions(
            Options{}.set<storage_experimental::ActiveReadStallTimeoutOption>(
                StallConfig{ms(0)})),
        clock);
    auto opts = conn->options();
    opts.set<storage_experimental::ActiveReadStallTimeoutOption>(
        StallConfig{ms(1000), 0.95});
    auto desc =
        conn->Open({MakeSpec("projects/_/buckets/b1", "obj"), opts}).get();
    ASSERT_STATUS_OK(desc);
    auto reader = (*desc)->Read({0, 100});
    ASSERT_THAT(reader, NotNull());
    auto r = seq.PopFrontWithName();
    desc->reset();
    r.first.set_value(false);
  }

  // 2. Client enabled + per-call min_timeout=0ms opts out (0 timers).
  {
    AsyncSequencer<bool> seq;
    auto stub = std::make_shared<storage::testing::MockStorageStub>();
    EXPECT_CALL(*stub, AsyncBidiReadObject)
        .WillOnce([&](CompletionQueue const&,
                      std::shared_ptr<grpc::ClientContext> const&,
                      google::cloud::internal::ImmutableOptions const&) {
          return MakeSequencedOpenStream(seq, "projects/_/buckets/b1", "R1");
        });
    auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
    EXPECT_CALL(*mock_cq, MakeRelativeTimer).Times(0);

    auto conn = std::make_shared<AsyncConnectionImpl>(
        CompletionQueue(mock_cq), std::shared_ptr<GrpcChannelRefresh>(), stub,
        TestOptions(
            Options{}.set<storage_experimental::ActiveReadStallTimeoutOption>(
                StallConfig{ms(1000), 0.99})),
        clock);
    auto opts = conn->options();
    opts.set<storage_experimental::ActiveReadStallTimeoutOption>(
        StallConfig{ms(0)});
    auto desc =
        conn->Open({MakeSpec("projects/_/buckets/b1", "obj"), opts}).get();
    ASSERT_STATUS_OK(desc);
    auto reader = (*desc)->Read({0, 100});
    ASSERT_THAT(reader, NotNull());
    auto r = seq.PopFrontWithName();
    desc->reset();
    r.first.set_value(false);
  }

  // 3. Client enabled + idle descriptor (no Read()) -> 0 timers.
  {
    AsyncSequencer<bool> seq;
    auto stub = std::make_shared<storage::testing::MockStorageStub>();
    EXPECT_CALL(*stub, AsyncBidiReadObject)
        .WillOnce([&](CompletionQueue const&,
                      std::shared_ptr<grpc::ClientContext> const&,
                      google::cloud::internal::ImmutableOptions const&) {
          return MakeSequencedOpenStream(seq, "projects/_/buckets/b1", "Idle");
        });
    auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
    EXPECT_CALL(*mock_cq, MakeRelativeTimer).Times(0);

    auto conn = std::make_shared<AsyncConnectionImpl>(
        CompletionQueue(mock_cq), std::shared_ptr<GrpcChannelRefresh>(), stub,
        TestOptions(
            Options{}.set<storage_experimental::ActiveReadStallTimeoutOption>(
                StallConfig{ms(1000), 0.99})),
        clock);
    auto desc =
        conn->Open({MakeSpec("projects/_/buckets/b1", "obj"), conn->options()})
            .get();
    ASSERT_STATUS_OK(desc);
    auto r = seq.PopFrontWithName();
    desc->reset();
    r.first.set_value(false);
  }
}

TEST(ConnectionStallRecoveryWiringTest, StallRecoveryReOpensAndDeliversData) {
  auto constexpr kBaseTimeout = ms(1000);
  auto clock = std::make_shared<FakeSteadyClock>();
  clock->SetTime(FakeSteadyClock::time_point(std::chrono::seconds(100)));
  AsyncSequencer<bool> seq;
  promise<StatusOr<std::chrono::system_clock::time_point>> timer_promise;
  std::atomic<bool> stream1_cancelled{false};

  auto stub = std::make_shared<storage::testing::MockStorageStub>();
  EXPECT_CALL(*stub, AsyncBidiReadObject)
      .WillOnce([&](CompletionQueue const&,
                    std::shared_ptr<grpc::ClientContext> const&,
                    google::cloud::internal::ImmutableOptions const&) {
        auto stream = std::make_unique<MockStream>();
        EXPECT_CALL(*stream, Start).WillOnce([] {
          return make_ready_future(true);
        });
        EXPECT_CALL(*stream, Write)
            .WillRepeatedly([](google::storage::v2::BidiReadObjectRequest const&,
                               grpc::WriteOptions) {
              return make_ready_future(true);
            });
        EXPECT_CALL(*stream, Read)
            .WillOnce([] {
              return make_ready_future(std::make_optional(
                  MakeInitialResponse("projects/_/buckets/b1", "obj1")));
            })
            .WillOnce([&] {
              return seq.PushBack("Stream1.Read").then([](auto) {
                return std::optional<
                    google::storage::v2::BidiReadObjectResponse>{};
              });
            });
        EXPECT_CALL(*stream, Cancel).WillOnce([&] {
          stream1_cancelled.store(true);
        });
        EXPECT_CALL(*stream, Finish).WillOnce([] {
          return make_ready_future(
              internal::CancelledError("stall cancel", GCP_ERROR_INFO()));
        });
        return std::unique_ptr<BidiReadStream>(std::move(stream));
      })
      .WillOnce([&](CompletionQueue const&,
                    std::shared_ptr<grpc::ClientContext> const&,
                    google::cloud::internal::ImmutableOptions const&) {
        auto stream = std::make_unique<MockStream>();
        EXPECT_CALL(*stream, Start).WillOnce([] {
          return make_ready_future(true);
        });
        EXPECT_CALL(*stream, Write)
            .WillOnce([](google::storage::v2::BidiReadObjectRequest const& req,
                         grpc::WriteOptions) {
              EXPECT_EQ(req.read_ranges_size(), 1);
              EXPECT_EQ(req.read_ranges(0).read_offset(), 0);
              EXPECT_EQ(req.read_ranges(0).read_length(), 11);
              return make_ready_future(true);
            });
        EXPECT_CALL(*stream, Read)
            .WillOnce([] {
              return make_ready_future(std::make_optional(
                  MakeChunkResponse(1, 0, "hello world", true)));
            })
            .WillOnce([&] {
              return seq.PushBack("Stream2.Read").then([](auto) {
                return std::optional<
                    google::storage::v2::BidiReadObjectResponse>{};
              });
            });
        EXPECT_CALL(*stream, Cancel).Times(AtMost(1));
        EXPECT_CALL(*stream, Finish).WillRepeatedly([] {
          return make_ready_future(Status{});
        });
        return std::unique_ptr<BidiReadStream>(std::move(stream));
      });

  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  EXPECT_CALL(*mock_cq, MakeRelativeTimer)
      .WillOnce([&](std::chrono::nanoseconds d) {
        EXPECT_EQ(std::chrono::duration_cast<ms>(d), kBaseTimeout);
        return timer_promise.get_future();
      });

  auto conn = std::make_shared<AsyncConnectionImpl>(
      CompletionQueue(mock_cq), std::shared_ptr<GrpcChannelRefresh>(), stub,
      TestOptions(
          Options{}.set<storage_experimental::ActiveReadStallTimeoutOption>(
              StallConfig{kBaseTimeout, 0.99})),
      clock);

  auto desc =
      conn->Open({MakeSpec("projects/_/buckets/b1", "obj1"), conn->options()})
          .get();
  ASSERT_STATUS_OK(desc);

  auto s1_read = seq.PopFrontWithName();
  auto reader = (*desc)->Read({0, 11});
  ASSERT_THAT(reader, NotNull());

  clock->AdvanceTime(kBaseTimeout);
  timer_promise.set_value(std::chrono::system_clock::now());
  EXPECT_TRUE(stream1_cancelled.load());

  s1_read.first.set_value(false);
  auto data = reader->Read().get();
  ASSERT_TRUE(absl::holds_alternative<storage::ReadPayload>(data));
  EXPECT_EQ(absl::get<storage::ReadPayload>(data).contents().front(),
            "hello world");
  EXPECT_THAT(reader->Read().get(), VariantWith<Status>(IsOk()));

  auto s2_read = seq.PopFrontWithName();
  desc->reset();
  s2_read.first.set_value(false);
}

TEST(ConnectionStallRecoveryWiringTest,
     PerBucketDelayIsolationAndPerCallMinFloor) {
  auto constexpr kBaseTimeout = ms(1000);
  auto clock = std::make_shared<FakeSteadyClock>();
  clock->SetTime(FakeSteadyClock::time_point(std::chrono::seconds(100)));
  AsyncSequencer<bool> seq;
  std::mutex timers_mu;
  std::vector<ms> recorded_delays;
  std::vector<promise<StatusOr<std::chrono::system_clock::time_point>>>
      timer_promises;

  auto get_delay = [&](std::size_t idx) {
    std::lock_guard<std::mutex> lk(timers_mu);
    return recorded_delays.at(idx);
  };
  auto timer_count = [&] {
    std::lock_guard<std::mutex> lk(timers_mu);
    return recorded_delays.size();
  };
  auto fire_timer = [&](std::size_t idx) {
    promise<StatusOr<std::chrono::system_clock::time_point>> p;
    {
      std::lock_guard<std::mutex> lk(timers_mu);
      p = std::move(timer_promises.at(idx));
    }
    p.set_value(std::chrono::system_clock::now());
  };

  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  EXPECT_CALL(*mock_cq, MakeRelativeTimer)
      .WillRepeatedly([&](std::chrono::nanoseconds d) {
        std::lock_guard<std::mutex> lk(timers_mu);
        recorded_delays.push_back(std::chrono::duration_cast<ms>(d));
        timer_promises.emplace_back();
        return timer_promises.back().get_future();
      });

  auto stub = std::make_shared<storage::testing::MockStorageStub>();
  EXPECT_CALL(*stub, AsyncBidiReadObject)
      .WillOnce([&](CompletionQueue const&,
                    std::shared_ptr<grpc::ClientContext> const&,
                    google::cloud::internal::ImmutableOptions const&) {
        return MakeSequencedOpenStream(seq, "projects/_/buckets/bucket-a",
                                       "A1");
      })
      .WillOnce([&](CompletionQueue const&,
                    std::shared_ptr<grpc::ClientContext> const&,
                    google::cloud::internal::ImmutableOptions const&) {
        return MakeSequencedOpenStream(seq, "projects/_/buckets/bucket-b",
                                       "B1");
      })
      .WillOnce([&](CompletionQueue const&,
                    std::shared_ptr<grpc::ClientContext> const&,
                    google::cloud::internal::ImmutableOptions const&) {
        return MakeSequencedOpenStream(seq, "projects/_/buckets/bucket-a",
                                       "A2");
      })
      .WillOnce([&](CompletionQueue const&,
                    std::shared_ptr<grpc::ClientContext> const&,
                    google::cloud::internal::ImmutableOptions const&) {
        return MakeSequencedOpenStream(seq, "projects/_/buckets/bucket-b",
                                       "B2");
      })
      .WillOnce([&](CompletionQueue const&,
                    std::shared_ptr<grpc::ClientContext> const&,
                    google::cloud::internal::ImmutableOptions const&) {
        return MakeSequencedOpenStream(seq, "projects/_/buckets/bucket-b",
                                       "B3");
      });

  auto conn = std::make_shared<AsyncConnectionImpl>(
      CompletionQueue(mock_cq), std::shared_ptr<GrpcChannelRefresh>(), stub,
      TestOptions(
          Options{}.set<storage_experimental::ActiveReadStallTimeoutOption>(
              StallConfig{kBaseTimeout, 0.95})),
      clock);

  // 1. Trigger a stall on bucket-a -> raises bucket-a's delay.
  auto desc_a1 = conn->Open({MakeSpec("projects/_/buckets/bucket-a", "obj1"),
                             conn->options()})
                     .get();
  ASSERT_STATUS_OK(desc_a1);
  auto a1_r = seq.PopFrontWithName();
  auto rd_a1 = (*desc_a1)->Read({0, 100});
  ASSERT_EQ(timer_count(), 1);
  EXPECT_EQ(get_delay(0), kBaseTimeout);

  clock->AdvanceTime(kBaseTimeout);
  fire_timer(0);

  // 2. bucket-b remains isolated at kBaseTimeout.
  auto desc_b1 = conn->Open({MakeSpec("projects/_/buckets/bucket-b", "obj1"),
                             conn->options()})
                     .get();
  ASSERT_STATUS_OK(desc_b1);
  auto b1_r = seq.PopFrontWithName();
  auto rd_b1 = (*desc_b1)->Read({0, 100});
  ASSERT_EQ(timer_count(), 2);
  EXPECT_EQ(get_delay(1), kBaseTimeout);

  // 3. Second descriptor on bucket-a shares bucket-a's elevated delay.
  auto desc_a2 = conn->Open({MakeSpec("projects/_/buckets/bucket-a", "obj2"),
                             conn->options()})
                     .get();
  ASSERT_STATUS_OK(desc_a2);
  auto a2_r = seq.PopFrontWithName();
  auto rd_a2 = (*desc_a2)->Read({0, 100});
  ASSERT_EQ(timer_count(), 3);
  EXPECT_THAT(get_delay(2), Gt(kBaseTimeout));

  // 4. Per-call min_timeout higher than client floor raises the floor.
  auto higher_opts = conn->options();
  higher_opts.set<storage_experimental::ActiveReadStallTimeoutOption>(
      StallConfig{ms(2500), 0.95});
  auto desc_b2 =
      conn->Open({MakeSpec("projects/_/buckets/bucket-b", "obj2"), higher_opts})
          .get();
  ASSERT_STATUS_OK(desc_b2);
  auto b2_r = seq.PopFrontWithName();
  auto rd_b2 = (*desc_b2)->Read({0, 100});
  ASSERT_EQ(timer_count(), 4);
  EXPECT_EQ(get_delay(3), ms(2500));

  // 5. Per-call positive min_timeout below client floor stays at client floor.
  auto lower_opts = conn->options();
  lower_opts.set<storage_experimental::ActiveReadStallTimeoutOption>(
      StallConfig{ms(200), 0.95});
  auto desc_b3 =
      conn->Open({MakeSpec("projects/_/buckets/bucket-b", "obj3"), lower_opts})
          .get();
  ASSERT_STATUS_OK(desc_b3);
  auto b3_r = seq.PopFrontWithName();
  auto rd_b3 = (*desc_b3)->Read({0, 100});
  ASSERT_EQ(timer_count(), 5);
  EXPECT_EQ(get_delay(4), kBaseTimeout);

  desc_a1->reset();
  desc_b1->reset();
  desc_a2->reset();
  desc_b2->reset();
  desc_b3->reset();
  a1_r.first.set_value(false);
  b1_r.first.set_value(false);
  a2_r.first.set_value(false);
  b2_r.first.set_value(false);
  b3_r.first.set_value(false);
}

}  // namespace
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
