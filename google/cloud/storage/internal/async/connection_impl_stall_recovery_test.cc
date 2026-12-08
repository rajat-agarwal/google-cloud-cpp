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
#include "google/cloud/testing_util/mock_completion_queue_impl.h"
#include "google/cloud/testing_util/status_matchers.h"
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN
namespace {

using ::google::cloud::testing_util::AsyncSequencer;
using ::google::cloud::testing_util::IsOkAndHolds;
using ::google::cloud::testing_util::MockCompletionQueueImpl;
using ::testing::NiceMock;
using ::testing::NotNull;

using BidiReadStream = google::cloud::AsyncStreamingReadWriteRpc<
    google::storage::v2::BidiReadObjectRequest,
    google::storage::v2::BidiReadObjectResponse>;
using MockStream = google::cloud::mocks::MockAsyncStreamingReadWriteRpc<
    google::storage::v2::BidiReadObjectRequest,
    google::storage::v2::BidiReadObjectResponse>;
using Response = google::storage::v2::BidiReadObjectResponse;

struct ParkedReadState {
  std::mutex mu;
  std::optional<promise<std::optional<Response>>> pending;
  bool released = false;

  future<std::optional<Response>> Park() {
    std::lock_guard<std::mutex> lk(mu);
    if (released) return make_ready_future(std::optional<Response>{});
    pending.emplace();
    return pending->get_future();
  }

  void Release() {
    std::optional<promise<std::optional<Response>>> p;
    {
      std::lock_guard<std::mutex> lk(mu);
      released = true;
      p = std::exchange(pending, std::nullopt);
    }
    if (p) p->set_value(std::nullopt);
  }
};

std::string FlattenRead(storage::AsyncReaderConnection::ReadResponse r) {
  auto const* payload = std::get_if<storage::ReadPayload>(&r);
  if (payload == nullptr) return {};
  std::string out;
  for (auto sv : payload->contents()) out.append(sv.data(), sv.size());
  return out;
}

std::unique_ptr<BidiReadStream> MakeOpenStream(
    std::function<future<bool>()> on_start,
    std::function<future<std::optional<Response>>()> after_first_read,
    std::function<void()> on_cancel, std::int64_t generation) {
  auto stream = std::make_unique<NiceMock<MockStream>>();
  ON_CALL(*stream, Start).WillByDefault(std::move(on_start));
  ON_CALL(*stream, Write).WillByDefault([](auto const&, auto) {
    return make_ready_future(true);
  });
  auto read_calls = std::make_shared<std::atomic<int>>(0);
  ON_CALL(*stream, Read)
      .WillByDefault(
          [read_calls, generation, after = std::move(after_first_read)] {
            if (read_calls->fetch_add(1) == 0) {
              Response response;
              response.mutable_metadata()->set_generation(generation);
              return make_ready_future(std::make_optional(std::move(response)));
            }
            return after();
          });
  ON_CALL(*stream, Cancel).WillByDefault(std::move(on_cancel));
  ON_CALL(*stream, Finish).WillByDefault([] {
    return make_ready_future(Status{});
  });
  return std::unique_ptr<BidiReadStream>(std::move(stream));
}

google::storage::v2::BidiReadObjectSpec MakeTestReadSpec() {
  google::storage::v2::BidiReadObjectSpec spec;
  spec.set_bucket("projects/_/buckets/test-bucket");
  spec.set_object("test-object");
  spec.set_generation(42);
  return spec;
}

Options TestOptions(Options options = {}) {
  using ms = std::chrono::milliseconds;
  options = internal::MergeOptions(
      std::move(options),
      Options{}
          .set<GrpcNumChannelsOption>(1)
          .set<storage::EnableMultiStreamOptimizationOption>(false)
          .set<storage::DownloadStallTimeoutOption>(std::chrono::seconds(0))
          .set<storage::DownloadChecksumValidationOption>(
              storage::ChecksumAlgorithm::kNone)
          .set<storage::ResumePolicyOption>(
              storage::LimitedErrorCountResumePolicy(0))
          .set<storage::AsyncRetryPolicyOption>(
              storage::LimitedErrorCountAsyncRetryPolicy(0).clone())
          .set<storage::BackoffPolicyOption>(
              storage::ExponentialBackoffPolicy(ms(1), ms(2), 2.0).clone()));
  return DefaultOptionsAsync(std::move(options));
}

class ConnectionStallRecoveryWiringTest : public ::testing::Test {
 protected:
  using OpenResult =
      StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>>;
  using OpenFuture = future<OpenResult>;
  using TimerFuture = future<StatusOr<std::chrono::system_clock::time_point>>;

  void ExpectTimers(std::vector<std::string> names) {
    if (names.empty()) {
      EXPECT_CALL(*mock_cq_, MakeRelativeTimer).Times(0);
      return;
    }
    int const count = static_cast<int>(names.size());
    EXPECT_CALL(*mock_cq_, MakeRelativeTimer)
        .Times(count)
        .WillRepeatedly(
            [this, names = std::move(names)](std::chrono::nanoseconds) {
              std::size_t const idx = timer_count_++;
              std::string const name =
                  idx < names.size() ? names[idx] : std::string("ExtraTimer");
              future<bool> step = sequencer_.PushBack(name);
              auto timer_promise = std::make_shared<
                  promise<StatusOr<std::chrono::system_clock::time_point>>>(
                  [this] { ++cancelled_timers_; });
              TimerFuture timer_future = timer_promise->get_future();
              step.then([timer_promise](future<bool> f) mutable {
                if (!f.get()) {
                  return timer_promise->set_value(internal::CancelledError(
                      "timer cancelled", GCP_ERROR_INFO()));
                }
                timer_promise->set_value(std::chrono::system_clock::now());
              });
              return timer_future;
            });
  }

  promise<bool> PopStep(char const* expected) {
    auto [p, name] = sequencer_.PopFrontWithName();
    EXPECT_EQ(name, expected);
    return std::move(p);
  }

  static std::unique_ptr<BidiReadStream> MakeImmediateStream(
      std::int64_t generation) {
    auto parked = std::make_shared<ParkedReadState>();
    return MakeOpenStream([] { return make_ready_future(true); },
                          [parked] { return parked->Park(); },
                          [parked] { parked->Release(); }, generation);
  }

  std::shared_ptr<AsyncConnectionImpl> MakeConnection(Options opts) {
    return std::make_shared<AsyncConnectionImpl>(
        CompletionQueue(mock_cq_), std::shared_ptr<GrpcChannelRefresh>(),
        mock_stub_, TestOptions(std::move(opts)));
  }

  static OpenFuture Open(std::shared_ptr<AsyncConnectionImpl> const& conn,
                         Options opts) {
    return conn->Open({MakeTestReadSpec(), std::move(opts)});
  }

  static OpenFuture Open(std::shared_ptr<AsyncConnectionImpl> const& conn) {
    return Open(conn, conn->options());
  }

  AsyncSequencer<bool> sequencer_;
  std::size_t timer_count_ = 0;
  std::atomic<int> cancelled_timers_{0};
  std::shared_ptr<storage::testing::MockStorageStub> mock_stub_ =
      std::make_shared<storage::testing::MockStorageStub>();
  std::shared_ptr<MockCompletionQueueImpl> mock_cq_ =
      std::make_shared<MockCompletionQueueImpl>();
};

TEST_F(ConnectionStallRecoveryWiringTest, GatingAndPerCallOverrides) {
  EXPECT_CALL(*mock_stub_, AsyncBidiReadObject).Times(3).WillRepeatedly([] {
    return MakeImmediateStream(42);
  });
  // 1) Client disabled + per-call opt-in: no-op because limiter is null.
  // 2) Client enabled + per-call opt-out (ActiveReadStallTimeoutOption(0ms)).
  // 3) Client enabled + idle descriptor (no Read() called).
  ExpectTimers({});

  auto disabled_conn = MakeConnection(Options{});
  Options per_call_on = disabled_conn->options();
  per_call_on.set<storage_experimental::ActiveReadStallTimeoutOption>(
      std::chrono::milliseconds(100));
  OpenResult res1 = Open(disabled_conn, std::move(per_call_on)).get();
  ASSERT_THAT(res1, IsOkAndHolds(NotNull()));
  auto reader1 = (*res1)->Read({0, 10});
  res1->reset();

  auto enabled_conn = MakeConnection(
      Options{}.set<storage_experimental::ActiveReadStallTimeoutOption>(
          std::chrono::milliseconds(100)));
  Options per_call_off = enabled_conn->options();
  per_call_off.set<storage_experimental::ActiveReadStallTimeoutOption>(
      std::chrono::milliseconds(0));
  OpenResult res2 = Open(enabled_conn, std::move(per_call_off)).get();
  ASSERT_THAT(res2, IsOkAndHolds(NotNull()));
  auto reader2 = (*res2)->Read({0, 10});
  res2->reset();

  OpenResult res3 = Open(enabled_conn).get();
  ASSERT_THAT(res3, IsOkAndHolds(NotNull()));
  res3->reset();
}

TEST_F(ConnectionStallRecoveryWiringTest, StallRecoveryReOpensAndDeliversData) {
  std::atomic<int> initial_cancels{0};
  auto replacement_parked = std::make_shared<ParkedReadState>();

  EXPECT_CALL(*mock_stub_, AsyncBidiReadObject)
      // 1) Initial Open() succeeds, then stalls after Read() is dispatched.
      .WillOnce([this, &initial_cancels] {
        auto stream = std::make_unique<NiceMock<MockStream>>();
        ON_CALL(*stream, Start).WillByDefault([] {
          return make_ready_future(true);
        });
        ON_CALL(*stream, Write).WillByDefault([](auto const&, auto) {
          return make_ready_future(true);
        });
        auto read_calls = std::make_shared<std::atomic<int>>(0);
        ON_CALL(*stream, Read).WillByDefault([this, read_calls] {
          if (read_calls->fetch_add(1) == 0) {
            Response r;
            r.mutable_metadata()->set_generation(42);
            return make_ready_future(std::make_optional(std::move(r)));
          }
          return sequencer_.PushBack("InitialStreamEnd").then([](auto) {
            return std::optional<Response>{};
          });
        });
        ON_CALL(*stream, Cancel).WillByDefault([&initial_cancels] {
          ++initial_cancels;
        });
        ON_CALL(*stream, Finish).WillByDefault([this] {
          return sequencer_.PushBack("InitialStreamFinish").then([](auto) {
            return Status(StatusCode::kCancelled, "stall cancelled");
          });
        });
        return std::unique_ptr<BidiReadStream>(std::move(stream));
      })
      // 2) Stall-recovery re-open delivers the full range cleanly.
      .WillOnce([replacement_parked] {
        auto stream = std::make_unique<NiceMock<MockStream>>();
        ON_CALL(*stream, Start).WillByDefault([] {
          return make_ready_future(true);
        });
        ON_CALL(*stream, Write)
            .WillByDefault(
                [](google::storage::v2::BidiReadObjectRequest const& req,
                   auto) {
                  EXPECT_EQ(req.read_ranges_size(), 1);
                  EXPECT_EQ(req.read_ranges(0).read_offset(), 0);
                  EXPECT_EQ(req.read_ranges(0).read_length(), 5);
                  return make_ready_future(true);
                });
        auto read_calls = std::make_shared<std::atomic<int>>(0);
        ON_CALL(*stream, Read).WillByDefault([read_calls, replacement_parked] {
          if (read_calls->fetch_add(1) == 0) {
            Response r;
            r.mutable_metadata()->set_generation(42);
            auto* dr = r.add_object_data_ranges();
            dr->mutable_read_range()->set_read_id(1);
            dr->mutable_read_range()->set_read_offset(0);
            dr->mutable_read_range()->set_read_length(5);
            dr->set_range_end(true);
            dr->mutable_checksummed_data()->set_content("hello");
            return make_ready_future(std::make_optional(std::move(r)));
          }
          return replacement_parked->Park();
        });
        ON_CALL(*stream, Cancel).WillByDefault([replacement_parked] {
          replacement_parked->Release();
        });
        ON_CALL(*stream, Finish).WillByDefault([] {
          return make_ready_future(Status{});
        });
        return std::unique_ptr<BidiReadStream>(std::move(stream));
      });

  // Only one active stall timer is armed (replacement delivers range_end=true
  // in first_response, immediately draining active_ranges).
  ExpectTimers({"ActiveStallTimer"});

  auto conn = MakeConnection(
      Options{}
          .set<storage_experimental::ActiveReadStallTimeoutOption>(
              std::chrono::milliseconds(1))
          .set<storage_experimental::StallRecoveryOverloadCooldownOption>(
              std::chrono::milliseconds(5000)));

  OpenFuture pending = Open(conn);
  OpenResult result = pending.get();
  ASSERT_THAT(result, IsOkAndHolds(NotNull()));
  promise<bool> initial_end = PopStep("InitialStreamEnd");

  auto reader = (*result)->Read({0, 5});
  promise<bool> stall_timer = PopStep("ActiveStallTimer");

  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  stall_timer.set_value(true);
  EXPECT_EQ(initial_cancels.load(), 1);

  initial_end.set_value(true);
  PopStep("InitialStreamFinish").set_value(true);

  EXPECT_EQ(FlattenRead(reader->Read().get()), "hello");
  result->reset();
}

}  // namespace
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
