// Copyright 2024 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "google/cloud/storage/internal/async/object_descriptor_impl.h"
#include "google/cloud/storage/async/options.h"
#include "google/cloud/storage/async/retry_policy.h"
#include "google/cloud/storage/internal/async/checksum_helpers.h"
#include "google/cloud/storage/internal/async/handle_redirect_error.h"
#include "google/cloud/storage/internal/async/multi_stream_manager.h"
#include "google/cloud/storage/internal/async/object_descriptor_reader_tracing.h"
#include "google/cloud/storage/internal/async/options.h"
#include "google/cloud/storage/internal/async/read_range.h"
#include "google/cloud/storage/internal/grpc/object_metadata_parser.h"
#include "google/cloud/storage/internal/grpc/scale_stall_timeout.h"
#include "google/cloud/storage/internal/hash_function.h"
#include "google/cloud/storage/internal/hash_function_impl.h"
#include "google/cloud/storage/internal/hash_validator.h"
#include "google/cloud/storage/internal/hash_validator_impl.h"
#include "google/cloud/storage/internal/hash_values.h"
#include "google/cloud/storage/internal/retry_logging.h"
#include "google/cloud/storage/options.h"
#include "google/cloud/grpc_error_delegate.h"
#include "google/cloud/internal/opentelemetry.h"
#include "google/cloud/log.h"
#include "google/rpc/status.pb.h"
#include <algorithm>
#include <array>
#include <chrono>
#include <limits>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

namespace {

// Close a stream that was opened but will not be used. `OpenStream::Cancel()`
// cancels the RPC and calls `Finish()` once no operations are pending, so the
// call completes instead of being abandoned.
void CloseUnusedStream(StatusOr<OpenStreamResult> const& result) {
  if (result && result->stream) result->stream->Cancel();
}

// Cancel an open whose result will not be used, and close the stream if it
// opens anyway. Must be invoked without holding any lock the continuations of
// @p pending acquire: both `cancel()` and `then()` may run them inline.
void CancelUnusedOpen(future<StatusOr<OpenStreamResult>> pending) {
  if (!pending.valid()) return;
  pending.cancel();
  pending.then(
      [](future<StatusOr<OpenStreamResult>> f) { CloseUnusedStream(f.get()); });
}

enum class InitialReadRangesCacheStatus {
  kNone,
  kMiss,
  kHit,
  kEvicted,
};

std::string_view CacheStatusToString(InitialReadRangesCacheStatus status) {
  switch (status) {
    case InitialReadRangesCacheStatus::kHit:
      return "HIT";
    case InitialReadRangesCacheStatus::kEvicted:
      return "EVICTED";
    case InitialReadRangesCacheStatus::kMiss:
      return "MISS";
    case InitialReadRangesCacheStatus::kNone:
      return "";
  }
  return "INVALID_STATUS";
}

// Per-stream geometric backoff probes at 1x, 2x, 4x of the bucket delay
// (levels 0, 1, 2); level 3 disarms active stall recovery and falls back to
// `DownloadStallTimeoutOption` (when configured > 0).
constexpr int kMaxStallBackoffLevel = 3;
// Continuous clean streaming bytes required to decay `stall_backoff_level` by
// 1 mid-range (supports long single-range reads without oscillating on small
// persistent-slow ranges).
constexpr std::int64_t kStallBackoffDecayBytes = std::int64_t{64} << 20;

// Computes the effective transport per-read stall timeout identically to
// `OpenObject::CreateRpc()`.
std::chrono::milliseconds ComputeScaledDownloadStallTimeout(
    Options const& options) {
  auto const duration =
      options.has<storage::DownloadStallTimeoutOption>()
          ? options.get<storage::DownloadStallTimeoutOption>()
          : std::chrono::seconds(0);
  auto const raw_min_rate =
      options.has<storage::DownloadStallMinimumRateOption>()
          ? options.get<storage::DownloadStallMinimumRateOption>()
          : 0;
  auto const min_rate =
      raw_min_rate > 0 ? static_cast<std::size_t>(raw_min_rate) : std::size_t{0};
  return ScaleStallTimeout(
      duration, min_rate,
      google::storage::v2::ServiceConstants::MAX_READ_CHUNK_BYTES);
}

std::shared_ptr<google::cloud::internal::SteadyClock const> ResolveClock(
    std::shared_ptr<google::cloud::internal::SteadyClock const> clock) {
  if (clock) return clock;
  static google::cloud::internal::SteadyClock const kDefaultClock;
  return std::shared_ptr<google::cloud::internal::SteadyClock const>(
      &kDefaultClock, [](google::cloud::internal::SteadyClock const*) {});
}

}  // namespace

ObjectDescriptorImpl::ObjectDescriptorImpl(
    std::unique_ptr<storage::ResumePolicy> resume_policy,
    OpenStreamFactory make_stream,
    google::storage::v2::BidiReadObjectSpec read_object_spec,
    std::shared_ptr<OpenStream> stream, Options options,
    std::function<bool()> transport_ok)
    // An empty clean-resume factory means "use `make_stream` for those
    // re-opens too", i.e. every re-open behaves the same way, including
    // whether it reports its retries.
    : ObjectDescriptorImpl(std::move(resume_policy), std::move(make_stream),
                           OpenStreamFactory{}, std::move(read_object_spec),
                           std::move(stream), std::move(options),
                           std::move(transport_ok), StallRecoveryConfig{}) {}

ObjectDescriptorImpl::ObjectDescriptorImpl(
    std::unique_ptr<storage::ResumePolicy> resume_policy,
    OpenStreamFactory make_stream, OpenStreamFactory make_clean_resume_stream,
    google::storage::v2::BidiReadObjectSpec read_object_spec,
    std::shared_ptr<OpenStream> stream, Options options,
    std::function<bool()> transport_ok, StallRecoveryConfig stall_recovery)
    : resume_policy_prototype_(std::move(resume_policy)),
      make_stream_(std::move(make_stream)),
      make_clean_resume_stream_(std::move(make_clean_resume_stream)),
      read_object_spec_(std::move(read_object_spec)),
      options_(std::move(options)),
      has_initial_read_ranges_(options_.has<ReadRangesOption>()),
      transport_ok_(std::move(transport_ok)),
      cq_(std::move(stall_recovery.cq)),
      active_stall_timeout_(stall_recovery.active_stall_timeout),
      download_stall_timeout_(ComputeScaledDownloadStallTimeout(options_)),
      bucket_delay_(std::move(stall_recovery.bucket_delay)),
      clock_(StallRecoveryEnabled() ? ResolveClock(std::move(stall_recovery.clock))
                                    : nullptr) {
  auto initial_read_stream = std::make_shared<ReadStream>(
      std::move(stream), resume_policy_prototype_->clone());
  if (clock_) {
    initial_read_stream->last_progress = clock_->Now();
  }
  // Notify the resume policy that the initial stream was established
  // successfully.
  initial_read_stream->resume_policy->OnStartSuccess();
  stream_manager_ = std::make_unique<StreamManager>(
      []() -> std::shared_ptr<ReadStream> { return nullptr; },  // NOLINT
      std::move(initial_read_stream));
  // Initialize the pacing limit from options if configured.
  if (options_.has<PreWarmBufferLimitOption>()) {
    max_prewarmed_buffer_size_ = options_.get<PreWarmBufferLimitOption>();
  }
  // If pre-warmed ranges are specified, initialize their `ReadRange` objects,
  // register them as active on the initial stream, and cache them.
  if (options_.has<ReadRangesOption>()) {
    auto const& ranges = options_.get<ReadRangesOption>();
    auto it = stream_manager_->GetFirstStream();
    if (it != stream_manager_->End()) {
      auto deduped_ranges = DeduplicateRanges(ranges);
      auto const prewarm_sent_at =
          clock_ ? std::make_optional(clock_->Now()) : std::nullopt;
      for (auto const& dr : deduped_ranges) {
        auto range_key = std::make_pair(dr.config.offset, dr.config.length);
        auto range = std::make_shared<ReadRange>(
            dr.config.offset, dr.config.length, read_object_spec_.bucket(),
            read_object_spec_.object());
        // Registering on the stream allows `OnRead` to route incoming data to
        // these ranges.
        it->active_ranges.emplace(dr.read_id, range);
        if (prewarm_sent_at.has_value()) {
          it->stream->range_epoch_at_add.emplace(dr.read_id,
                                                 it->stream->slow_epoch);
          it->stream->range_sent_at.emplace(dr.read_id, *prewarm_sent_at);
        }
        // Cache them so subsequent `Read()` calls can claim them.
        auto [cache_it, inserted] = prewarmed_ranges_.emplace(
            range_key, PrewarmedRange{range, dr.read_id});
        // Mark them as unclaimed for pacing checks and store the iterator.
        unclaimed_ranges_.emplace(dr.read_id, UnclaimedRangeState{0, cache_it});
      }
      // Ensure new dynamically requested ranges use IDs that don't conflict
      // with pre-warmed ones.
      if (!deduped_ranges.empty()) {
        read_id_generator_ = deduped_ranges.back().read_id;
      }
    }
  }
}

ObjectDescriptorImpl::~ObjectDescriptorImpl() { Cancel(); }

void ObjectDescriptorImpl::Start(
    google::storage::v2::BidiReadObjectResponse first_response) {
  std::unique_lock<std::mutex> lk(mu_);
  auto it = stream_manager_->GetFirstStream();
  if (it == stream_manager_->End()) return;
  std::shared_ptr<ReadStream> read_stream = it->stream;
  std::shared_ptr<OpenStream> current_stream = read_stream->stream;
  lk.unlock();
  OnRead(read_stream, current_stream, std::move(first_response));
  // Acquire lock and queue the background stream if multi-stream optimization
  // is enabled.
  if (options_.get<storage::EnableMultiStreamOptimizationOption>()) {
    lk.lock();
    AssurePendingStreamQueued(lk);
  }
}

bool ObjectDescriptorImpl::IsOpen() const {
  {
    std::scoped_lock<std::mutex> lk(mu_);
    if (cancelled_) return false;
    if (stream_manager_->Empty()) return false;
  }
  return !transport_ok_ || transport_ok_();
}

void ObjectDescriptorImpl::Cancel() {
  std::vector<google::cloud::future<void>> timers_to_cancel;
  std::vector<std::shared_ptr<OpenStream>> streams_to_cancel;
  future<StatusOr<OpenStreamResult>> pending_stream;
  std::unordered_map<std::int64_t, future<void>> pending_opens;
  {
    std::unique_lock<std::mutex> lk(mu_);
    if (cancelled_) return;
    cancelled_ = true;
    if (stream_manager_) {
      stream_manager_->ForEach([&](StreamManager::Stream& s) {
        if (!s.stream) return;
        if (auto timer = CancelStallTimerLocked(s.stream); timer.valid()) {
          timers_to_cancel.push_back(std::move(timer));
        }
        if (s.stream->stream) {
          streams_to_cancel.push_back(s.stream->stream);
        }
      });
    }
    pending_stream = std::move(pending_stream_);
    pending_opens.swap(pending_opens_);
  }
  // Cancelling a future or stream may run its continuation inline, and the
  // continuations acquire `mu_`.
  for (auto& timer : timers_to_cancel) timer.cancel();
  CancelUnusedOpen(std::move(pending_stream));
  for (auto& [id, open] : pending_opens) {
    if (open.valid()) open.cancel();
  }
  for (auto& stream : streams_to_cancel) stream->Cancel();
}

std::optional<google::storage::v2::Object> ObjectDescriptorImpl::metadata()
    const {
  std::unique_lock<std::mutex> lk(mu_);
  return metadata_;
}

void ObjectDescriptorImpl::AssurePendingStreamQueued(
    std::unique_lock<std::mutex> const&) {
  // Only `MakeSubsequentStream()` uses the background stream. Without the
  // multi-stream optimization, or after `Cancel()`, nothing would.
  if (cancelled_ ||
      !options_.get<storage::EnableMultiStreamOptimizationOption>()) {
    return;
  }
  if (pending_stream_.valid()) return;
  auto request = google::storage::v2::BidiReadObjectRequest{};

  *request.mutable_read_object_spec() = read_object_spec_;
  pending_stream_ = make_stream_(std::move(request));
}

void ObjectDescriptorImpl::TrackPendingOpen(
    future<StatusOr<OpenStreamResult>> pending, OnOpen on_open) {
  std::unique_lock<std::mutex> lk(mu_);
  if (cancelled_) {
    lk.unlock();
    CancelUnusedOpen(std::move(pending));
    return;
  }
  std::int64_t const id = ++pending_open_id_generator_;
  pending_opens_.emplace(id, future<void>{});
  // `then()` runs the continuation inline if `pending` is already satisfied,
  // and the continuation acquires `mu_`.
  lk.unlock();
  future<void> done =
      pending.then([w = WeakFromThis(), id, on_open = std::move(on_open)](
                       future<StatusOr<OpenStreamResult>> f) {
        StatusOr<OpenStreamResult> result = f.get();
        std::shared_ptr<ObjectDescriptorImpl> self = w.lock();
        if (!self) {
          CloseUnusedStream(result);
          return;
        }
        {
          std::scoped_lock<std::mutex> self_lock(self->mu_);
          self->pending_opens_.erase(id);
        }
        on_open(*self, std::move(result));
      });
  lk.lock();
  if (cancelled_) {
    // `Cancel()` ran while `mu_` was released and could not reach `done`.
    lk.unlock();
    done.cancel();
    return;
  }
  // If the entry is gone the continuation already ran.
  auto it = pending_opens_.find(id);
  if (it != pending_opens_.end()) it->second = std::move(done);
}

void ObjectDescriptorImpl::MakeSubsequentStream() {
  if (!options_.get<storage::EnableMultiStreamOptimizationOption>()) {
    // Do nothing if multi-stream optimization is disabled.
    return;
  }

  std::unique_lock<std::mutex> lk(mu_);
  // Reuse an idle stream if possible. A stream undergoing reconnection
  // (resuming == true) must not be treated as idle, as it cannot accept new
  // read ranges immediately.
  if (stream_manager_->ReuseIdleStreamToFront(
          [](StreamManager::Stream const& s) {
            auto const* rs = s.stream.get();
            return rs != nullptr && s.active_ranges.empty() &&
                   !rs->write_pending && !rs->resuming &&
                   !rs->stall_recovery_triggered;
          })) {
    return;
  }
  // Proactively create a new stream if needed.
  AssurePendingStreamQueued(lk);
  if (!pending_stream_.valid()) return;
  future<StatusOr<OpenStreamResult>> stream_future = std::move(pending_stream_);
  lk.unlock();

  TrackPendingOpen(
      std::move(stream_future),
      [](ObjectDescriptorImpl& self, StatusOr<OpenStreamResult> stream_result) {
        self.OnSubsequentStream(std::move(stream_result));
      });
}

void ObjectDescriptorImpl::OnSubsequentStream(
    StatusOr<OpenStreamResult> stream_result) {
  if (!stream_result) {
    // Stream creation failed.
    // The next call to AssurePendingStreamQueued will retry creation.
    return;
  }

  std::unique_lock<std::mutex> lk(mu_);
  if (cancelled_) {
    lk.unlock();
    CloseUnusedStream(stream_result);
    return;
  }

  std::shared_ptr<ReadStream> read_stream = std::make_shared<ReadStream>(
      std::move(stream_result->stream), resume_policy_prototype_->clone());
  if (clock_) {
    read_stream->last_progress = clock_->Now();
  }
  read_stream->resume_policy->OnStartSuccess();

  stream_manager_->AddStream(read_stream);

  // Now that we consumed pending_stream_, queue the next one immediately.
  AssurePendingStreamQueued(lk);

  std::shared_ptr<OpenStream> new_stream = read_stream->stream;
  lk.unlock();
  OnRead(read_stream, new_stream, std::move(stream_result->first_response));
}

std::unique_ptr<storage::AsyncReaderConnection> ObjectDescriptorImpl::Read(
    ReadParams p) {
  // Calculate the download limit (number of bytes to read) based on GCS range
  // read options:
  // 1. If `p.start < 0`, this is a tail read (ReadLast). The limit is the
  // absolute value of `p.start`.
  //    We handle the overflow edge case where `p.start` is the minimum signed
  //    value.
  // 2. If `p.start >= 0` and `p.length > 0`, this is a standard range request
  // (ReadRange). The limit is `p.length`.
  // 3. Otherwise, the limit is not set (unlimited / read to end).
  std::optional<std::int64_t> limit;
  if (p.start < 0) {
    if (p.start == (std::numeric_limits<std::int64_t>::min)()) {
      limit = (std::numeric_limits<std::int64_t>::max)();
    } else {
      limit = -p.start;
    }
  } else if (p.length > 0) {
    limit = p.length;
  }

  std::unique_lock<std::mutex> lk(mu_);
  // Check if this range matches a pre-warmed range.
  auto cache_key = std::make_pair(p.start, p.length);
  auto cache_it = prewarmed_ranges_.find(cache_key);
  auto cache_status = has_initial_read_ranges_
                          ? InitialReadRangesCacheStatus::kMiss
                          : InitialReadRangesCacheStatus::kNone;

  if (cache_it != prewarmed_ranges_.end()) {
    cache_status = InitialReadRangesCacheStatus::kHit;
    // Cache hit. Claim the pre-warmed range and return it to the user.
    auto prewarmed = std::move(cache_it->second);
    prewarmed_ranges_.erase(cache_it);
    // Mark as claimed so we stop applying pacing constraints to it, and
    // reclaim the buffer budget used by this range atomically under the lock.
    auto unclaimed_it = unclaimed_ranges_.find(prewarmed.read_id);
    if (unclaimed_it != unclaimed_ranges_.end()) {
      total_prewarmed_bytes_buffered_ -= unclaimed_it->second.bytes_buffered;
      unclaimed_ranges_.erase(unclaimed_it);
    }
    lk.unlock();
    if (!internal::TracingEnabled(options_)) {
      return std::unique_ptr<storage::AsyncReaderConnection>(
          std::make_unique<ObjectDescriptorReader>(std::move(prewarmed.range)));
    }
    return MakeTracingObjectDescriptorReader(std::move(prewarmed.range),
                                             CacheStatusToString(cache_status));
  }

  // If not hit, check if it was evicted earlier due to pacing.
  if (evicted_ranges_.erase(cache_key) != 0) {
    cache_status = InitialReadRangesCacheStatus::kEvicted;
  }

  // Full-object checksum validation (both CRC32C and MD5) is only supported for
  // full-object reads (starting at offset 0 and reading the entire object) of
  // finalized objects.
  //
  // For unfinalized objects, full-object checksum validation is bypassed
  // because the object size and checksums can dynamically change as data is
  // appended, while chunk-level CRC32C validation continues to protect data on
  // the wire.
  //
  // Note that MD5 validation is not supported for partial/ranged reads because
  // GCS does not compute or send chunk-level MD5 checksums (unlike CRC32C,
  // which is validated per-chunk on the gRPC layer).
  bool const is_finalized =
      metadata_.has_value() && metadata_->has_finalize_time();
  bool const is_full_read = is_finalized && (p.start == 0) &&
                            (p.length == 0 || p.length >= metadata_->size());

  std::shared_ptr<storage::internal::HashFunction> hash_function =
      CreateHashFunction(is_full_read);
  std::unique_ptr<storage::internal::HashValidator> hash_validator =
      CreateHashValidator(is_full_read, lk);

  auto range = std::make_shared<ReadRange>(
      p.start, limit, std::move(hash_function), std::move(hash_validator),
      read_object_spec_.bucket(), read_object_spec_.object());

  if (stream_manager_->Empty()) {
    lk.unlock();
    range->OnFinish(Status(StatusCode::kFailedPrecondition,
                           "Cannot read object, all streams failed"));
    if (!internal::TracingEnabled(options_)) {
      return std::unique_ptr<storage::AsyncReaderConnection>(
          std::make_unique<ObjectDescriptorReader>(std::move(range)));
    }
    return MakeTracingObjectDescriptorReader(std::move(range),
                                             CacheStatusToString(cache_status));
  }

  // Prioritize selecting a healthy stream that is not undergoing reconnection.
  // If all streams are currently reconnecting, fall back to the least busy
  // resuming stream so that the range is queued in next_request and dispatched
  // upon reconnection completion in OnResume().
  auto it =
      stream_manager_->GetLeastBusyStream([](StreamManager::Stream const& s) {
        auto const* rs = s.stream.get();
        return rs != nullptr && !rs->resuming && !rs->stall_recovery_triggered;
      });
  if (it == stream_manager_->End()) {
    it = stream_manager_->GetLeastBusyStream();
  }
  bool const was_idle = it->active_ranges.empty();
  std::shared_ptr<ReadStream> read_stream = it->stream;
  std::int64_t const id = ++read_id_generator_;
  it->active_ranges.emplace(id, range);
  if (clock_) {
    read_stream->range_epoch_at_add.emplace(id, read_stream->slow_epoch);
  }
  if (was_idle && clock_) {
    read_stream->last_progress = clock_->Now();
  }
  PendingStallTimer pending_timer;
  if (StallRecoveryEnabled()) {
    pending_timer = PrepareStallTimerLocked(it);
  }
  auto& read_range = *read_stream->next_request.add_read_ranges();
  read_range.set_read_id(id);
  read_range.set_read_offset(p.start);
  read_range.set_read_length(p.length);
  Flush(std::move(lk), read_stream);
  ScheduleStallTimer(std::move(pending_timer));

  if (!internal::TracingEnabled(options_)) {
    return std::unique_ptr<storage::AsyncReaderConnection>(
        std::make_unique<ObjectDescriptorReader>(std::move(range)));
  }
  return MakeTracingObjectDescriptorReader(std::move(range),
                                           CacheStatusToString(cache_status));
}

std::shared_ptr<storage::internal::HashFunction>
ObjectDescriptorImpl::CreateHashFunction(bool is_full_read) const {
  auto const settings = GetDownloadChecksumSettings(options_);
  auto const enable_crc32c = settings.enable_crc32c;
  auto const enable_md5 = settings.enable_md5;

  if (enable_crc32c) {
    std::unique_ptr<storage::internal::HashFunction> child;
    if (is_full_read) {
      if (enable_md5) {
        child = std::make_unique<storage::internal::CompositeFunction>(
            std::make_unique<storage::internal::Crc32cHashFunction>(),
            storage::internal::MD5HashFunction::Create());
      } else {
        child = std::make_unique<storage::internal::Crc32cHashFunction>();
      }
    } else {
      child = storage::internal::CreateNullHashFunction();
    }
    return std::make_shared<storage::internal::Crc32cMessageHashFunction>(
        std::move(child));
  }
  if (enable_md5 && is_full_read) {
    return std::shared_ptr<storage::internal::HashFunction>(
        storage::internal::MD5HashFunction::Create());
  }
  return std::shared_ptr<storage::internal::HashFunction>(
      storage::internal::CreateNullHashFunction());
}

std::unique_ptr<storage::internal::HashValidator>
ObjectDescriptorImpl::CreateHashValidator(
    bool is_full_read, std::unique_lock<std::mutex> const&) const {
  if (!is_full_read) {
    return storage::internal::CreateNullHashValidator();
  }

  auto const settings = GetDownloadChecksumSettings(options_);
  auto const enable_crc32c = settings.enable_crc32c;
  auto const enable_md5 = settings.enable_md5;

  std::unique_ptr<storage::internal::HashValidator> hash_validator;
  if (enable_crc32c && enable_md5) {
    hash_validator = std::make_unique<storage::internal::CompositeValidator>(
        std::make_unique<storage::internal::Crc32cHashValidator>(),
        std::make_unique<storage::internal::MD5HashValidator>());
  } else if (enable_crc32c) {
    hash_validator = std::make_unique<storage::internal::Crc32cHashValidator>();
  } else if (enable_md5) {
    hash_validator = std::make_unique<storage::internal::MD5HashValidator>();
  } else {
    return storage::internal::CreateNullHashValidator();
  }

  // Process the expected hashes from metadata
  storage::internal::HashValues hashes;
  if (metadata_.has_value() && metadata_->has_checksums()) {
    auto const& checksums = metadata_->checksums();
    if (checksums.has_crc32c()) {
      hashes =
          Merge(std::move(hashes),
                storage::internal::HashValues{
                    storage_internal::Crc32cFromProto(checksums.crc32c()), {}});
    }
    if (!checksums.md5_hash().empty()) {
      hashes =
          Merge(std::move(hashes),
                storage::internal::HashValues{
                    {}, storage_internal::MD5FromProto(checksums.md5_hash())});
    }
  }
  hash_validator->ProcessHashValues(hashes);
  return hash_validator;
}

void ObjectDescriptorImpl::Flush(
    std::unique_lock<std::mutex> lk,
    std::shared_ptr<ReadStream> const& read_stream) {
  if (!read_stream || read_stream->resuming ||
      read_stream->stall_recovery_triggered || read_stream->write_pending ||
      read_stream->next_request.read_ranges().empty()) {
    return;
  }
  read_stream->write_pending = true;
  google::storage::v2::BidiReadObjectRequest request;
  request.Swap(&read_stream->next_request);
  if (clock_) {
    auto const now = clock_->Now();
    for (auto const& r : request.read_ranges()) {
      read_stream->range_sent_at[r.read_id()] = now;
    }
  }

  // Assign CurrentStream to a temporary variable to prevent
  // lifetime extension which can cause the lock to be held until the
  // end of the block.
  std::shared_ptr<OpenStream> current_stream = read_stream->stream;
  lk.unlock();
  current_stream->Write(std::move(request))
      .then([w = WeakFromThis(), read_stream, current_stream](auto f) {
        if (auto self = w.lock()) {
          self->OnWrite(read_stream, current_stream, f.get());
        }
      });
}

void ObjectDescriptorImpl::OnWrite(
    std::shared_ptr<ReadStream> const& read_stream,
    std::shared_ptr<OpenStream> const& stream, bool ok) {
  std::unique_lock<std::mutex> lk(mu_);
  // Discard callbacks from stale or removed streams (e.g. if the stream was
  // replaced during reconnection or removed after an error).
  auto it = stream_manager_->Find(read_stream);
  if (it == stream_manager_->End() || !it->stream ||
      it->stream->stream != stream) {
    return;
  }
  if (!ok) return DoFinish(std::move(lk), read_stream, stream);
  it->stream->write_pending = false;
  Flush(std::move(lk), read_stream);
}

void ObjectDescriptorImpl::DoRead(
    std::unique_lock<std::mutex> lk,
    std::shared_ptr<ReadStream> const& read_stream) {
  if (!read_stream || read_stream->read_pending) return;
  read_stream->read_pending = true;

  // Assign CurrentStream to a temporary variable to prevent
  // lifetime extension which can cause the lock to be held until the
  // end of the block.
  std::shared_ptr<OpenStream> current_stream = read_stream->stream;
  lk.unlock();
  current_stream->Read().then(
      [w = WeakFromThis(), read_stream, current_stream](auto f) {
        if (auto self = w.lock()) {
          self->OnRead(read_stream, current_stream, f.get());
        }
      });
}

void ObjectDescriptorImpl::OnRead(
    std::shared_ptr<ReadStream> const& read_stream,
    std::shared_ptr<OpenStream> const& stream,
    std::optional<google::storage::v2::BidiReadObjectResponse> response) {
  std::unique_lock<std::mutex> lk(mu_);
  // Discard callbacks from stale or removed streams (e.g. if the stream was
  // replaced during reconnection or removed after an error).
  auto it = stream_manager_->Find(read_stream);
  if (it == stream_manager_->End() || !it->stream ||
      it->stream->stream != stream) {
    return;
  }
  it->stream->read_pending = false;

  if (!response) return DoFinish(std::move(lk), read_stream, stream);
  bool const had_data = !response->object_data_ranges().empty();
  // Stack-backed buffer for per-range first-byte samples to avoid heap
  // allocations under `mu_` on the hot read path.
  std::array<google::cloud::internal::SteadyClock::duration, 8>
      inline_samples{};
  std::size_t inline_sample_count = 0;
  std::vector<google::cloud::internal::SteadyClock::duration> overflow_samples;
  if (clock_ && had_data) {
    auto const now = clock_->Now();
    auto const gap =
        it->stream->last_progress.has_value()
            ? (now - *it->stream->last_progress)
            : google::cloud::internal::SteadyClock::duration::zero();
    it->stream->last_progress = now;
    std::int64_t chunk_bytes = 0;
    for (auto const& range_data : response->object_data_ranges()) {
      std::int64_t const id = range_data.read_range().read_id();
      chunk_bytes += static_cast<std::int64_t>(
          range_data.checksummed_data().content().size());
      auto sent_it = it->stream->range_sent_at.find(id);
      if (sent_it != it->stream->range_sent_at.end()) {
        auto const ttfb = now - sent_it->second;
        it->stream->range_sent_at.erase(sent_it);
        // Use `min(ttfb, gap)` (equivalently `now - max(sent_at,
        // last_progress)`): equals true wire TTFB on unqueued streams while
        // excluding head-of-line queueing delay on pipelined streams so
        // `DynamicDelay` tracks the same stall gap the timer measures without
        // starving decay on busy streams.
        auto const sample = (std::min)(ttfb, gap);
        if (bucket_delay_ &&
            sample >= google::cloud::internal::SteadyClock::duration::zero()) {
          if (inline_sample_count < inline_samples.size()) {
            inline_samples[inline_sample_count++] = sample;
          } else {
            overflow_samples.push_back(sample);
          }
        }
      }
    }
    auto const bucket_delay = BucketDelay();
    if (gap >= bucket_delay) {
      ++it->stream->slow_epoch;
      it->stream->clean_bytes = 0;
    } else if (it->stream->stall_backoff_level > 0 && chunk_bytes > 0) {
      it->stream->clean_bytes += chunk_bytes;
      if (it->stream->clean_bytes >= kStallBackoffDecayBytes) {
        --it->stream->stall_backoff_level;
        it->stream->clean_bytes = 0;
      }
    }
  } else if (clock_ && !it->stream->last_progress.has_value()) {
    it->stream->last_progress = clock_->Now();
  }
  if (response->has_metadata()) {
    metadata_ = std::move(*response->mutable_metadata());
  }
  if (response->has_read_handle()) {
    *read_object_spec_.mutable_read_handle() =
        std::move(*response->mutable_read_handle());
  }
  auto copy = it->active_ranges;
  bool is_transcoded = false;
  std::optional<std::int64_t> object_size;
  if (metadata_.has_value()) {
    is_transcoded = metadata_->content_encoding() == "gzip";
    object_size = metadata_->size();
  }
  // Release the lock while notifying the ranges. The notifications may trigger
  // application code, and that code may callback on this class.
  lk.unlock();
  for (std::size_t i = 0; i < inline_sample_count; ++i) {
    bucket_delay_->Update(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            inline_samples[i]));
  }
  for (auto const& sample : overflow_samples) {
    bucket_delay_->Update(
        std::chrono::duration_cast<std::chrono::nanoseconds>(sample));
  }

  for (auto& range_data : *response->mutable_object_data_ranges()) {
    std::int64_t id = range_data.read_range().read_id();
    auto const l = copy.find(id);
    if (l == copy.end()) continue;

    auto range = l->second;
    std::size_t chunk_size = range_data.checksummed_data().content().size();

    bool evict = false;
    lk.lock();
    // Verify the range is still active under the lock. Because `OnRead`
    // processes chunks in batches, an earlier chunk in the same batch could
    // breach the pacing limit and evict a subsequent chunk's range.
    auto it_curr = stream_manager_->Find(read_stream);
    bool active = (it_curr != stream_manager_->End()) &&
                  (it_curr->active_ranges.count(id) != 0);
    if (active) {
      evict = ApplyPacingAndCheckEviction(id, chunk_size, it_curr);
    }
    lk.unlock();
    if (active) {
      if (evict) {
        // Complete the evicted range with an error.
        range->OnFinish(Status(StatusCode::kResourceExhausted,
                               "Evicted pre-warmed range due to pacing limit"));
      } else {
        // Deliver data to the range.
        // TODO(#15104) - Consider returning if the range is done, and then
        // skipping CleanupDoneRanges().
        range->OnRead(std::move(range_data), is_transcoded, object_size);
      }
    }
  }
  lk.lock();
  auto it_final = stream_manager_->Find(read_stream);
  if (it_final == stream_manager_->End() || !it_final->stream) return;
  // Refresh `last_progress` after delivering data chunks so time spent in
  // inline application continuations (when `read_pending == false`) is never
  // charged against the server's stall timeout. Non-data frames (metadata /
  // read_handle only) intentionally do not refresh `last_progress`.
  if (clock_ && had_data) {
    it_final->stream->last_progress = clock_->Now();
  }
  if (clock_) {
    ReconcileCompletedRangesLocked(it_final);
  }
  stream_manager_->CleanupDoneRanges(it_final);
  google::cloud::future<void> cancel_timer;
  PendingStallTimer pending_timer;
  if (it_final->active_ranges.empty()) {
    cancel_timer = CancelStallTimerLocked(it_final->stream);
  } else if (StallRecoveryEnabled()) {
    pending_timer = PrepareStallTimerLocked(it_final);
  }
  DoRead(std::move(lk), read_stream);
  if (cancel_timer.valid()) cancel_timer.cancel();
  ScheduleStallTimer(std::move(pending_timer));
}

bool ObjectDescriptorImpl::ApplyPacingAndCheckEviction(std::int64_t id,
                                                       std::size_t chunk_size,
                                                       StreamIterator it) {
  auto unclaimed_it = unclaimed_ranges_.find(id);
  if (unclaimed_it == unclaimed_ranges_.end()) return false;

  if (total_prewarmed_bytes_buffered_ + chunk_size >
      max_prewarmed_buffer_size_) {
    // Evict the range if it exceeds the pacing limit.
    total_prewarmed_bytes_buffered_ -= unclaimed_it->second.bytes_buffered;
    // Cap tombstone set size to prevent unbounded memory growth in long-lived
    // descriptors where pre-warmed ranges are evicted but never requested.
    if (evicted_ranges_.size() < 1000) {
      evicted_ranges_.insert(unclaimed_it->second.cache_it->first);
    }
    prewarmed_ranges_.erase(unclaimed_it->second.cache_it);
    unclaimed_ranges_.erase(unclaimed_it);

    // Erasing from active_ranges ensures we ignore any subsequent GCS chunks
    // for this range.
    it->active_ranges.erase(id);
    if (clock_ && it->stream) {
      it->stream->range_epoch_at_add.erase(id);
      it->stream->range_sent_at.erase(id);
    }
    return true;
  }

  // Track buffered data size for pacing.
  unclaimed_it->second.bytes_buffered += chunk_size;
  total_prewarmed_bytes_buffered_ += chunk_size;
  return false;
}

void ObjectDescriptorImpl::DoFinish(
    std::unique_lock<std::mutex> lk,
    std::shared_ptr<ReadStream> const& read_stream,
    std::shared_ptr<OpenStream> const& stream) {
  // Discard finish requests if the stream was already replaced or removed.
  auto it = stream_manager_->Find(read_stream);
  if (it == stream_manager_->End() || !it->stream ||
      it->stream->stream != stream) {
    return;
  }
  it->stream->read_pending = false;
  auto cancel_timer = CancelStallTimerLocked(it->stream);
  // Assign CurrentStream to a temporary variable to prevent
  // lifetime extension which can cause the lock to be held until the
  // end of the block.
  auto current_stream = it->stream->stream;
  lk.unlock();
  if (cancel_timer.valid()) cancel_timer.cancel();
  auto pending = current_stream->Finish();
  if (!pending.valid()) return;
  pending.then([w = WeakFromThis(), read_stream, current_stream](auto f) {
    if (auto self = w.lock()) {
      self->OnFinish(read_stream, current_stream, f.get());
    }
  });
}

void ObjectDescriptorImpl::OnFinish(
    std::shared_ptr<ReadStream> const& read_stream,
    std::shared_ptr<OpenStream> const& stream, Status const& status) {
  {
    std::unique_lock<std::mutex> lk(mu_);
    // Discard callbacks if cancelled or from stale/removed streams.
    if (cancelled_) return;
    auto it = stream_manager_->Find(read_stream);
    if (it == stream_manager_->End() || !it->stream ||
        it->stream->stream != stream) {
      return;
    }
  }
  auto proto_status = ExtractGrpcStatus(status);

  ResumeKind const kind = ClassifyFinish(read_stream, status, proto_status);
  if (kind != ResumeKind::kNo) {
    return Resume(read_stream, status, proto_status, kind);
  }
  std::unique_lock<std::mutex> lk(mu_);
  // Re-verify stream identity under lock because ClassifyFinish() releases and
  // re-acquires the mutex while notifying range callbacks, during which time
  // another thread or callback could have modified or replaced the stream.
  if (cancelled_) return;
  auto it = stream_manager_->Find(read_stream);
  if (it == stream_manager_->End() || !it->stream ||
      it->stream->stream != stream) {
    return;
  }
  auto cancel_timer = CancelStallTimerLocked(it->stream);
  stream_manager_->RemoveStreamAndNotifyRanges(it, status);
  // Since a stream died, we might want to ensure a replacement is queued.
  AssurePendingStreamQueued(lk);
  lk.unlock();
  if (cancel_timer.valid()) cancel_timer.cancel();
}

void ObjectDescriptorImpl::Resume(
    std::shared_ptr<ReadStream> const& read_stream, Status const& status,
    google::rpc::Status const& proto_status, ResumeKind kind) {
  std::unique_lock<std::mutex> lk(mu_);
  if (cancelled_) return;
  auto it = stream_manager_->Find(read_stream);
  if (it == stream_manager_->End() || !it->stream) return;
  // Set resuming flag to true to prevent any concurrent Flush() from writing
  // to the dying stream while we establish a new one.
  it->stream->resuming = true;
  it->stream->stall_recovery_resuming = (kind == ResumeKind::kStallRecovery);
  it->stream->next_request.Clear();
  auto cancel_timer = CancelStallTimerLocked(it->stream);
  auto current_stream = it->stream->stream;
  // This call needs to happen inside the lock, as it may modify
  // `read_object_spec_`.
  ApplyRedirectErrors(read_object_spec_, proto_status);
  auto request = google::storage::v2::BidiReadObjectRequest{};
  *request.mutable_read_object_spec() = read_object_spec_;
  for (auto const& kv : it->active_ranges) {
    auto range = kv.second->RangeForResume(kv.first);
    if (!range) continue;
    *request.add_read_ranges() = *std::move(range);
  }
  // Only a transient stream-level failure the resume policy agreed to retry is
  // a retry. The other ways to get here are not:
  //
  // - A stream that ends cleanly is resumed as well, because
  //   `ResumePolicy::OnFinish()` returns `kContinue` for an OK status.
  //   Reporting it would put a warning on every completed download.
  // - A per-range `BidiReadObjectError` also ends the stream, but those ranges
  //   have already been completed with their own status, which may well be
  //   permanent. The stream is re-opened to carry whatever is left, and
  //   describing that as a transient error retried would be wrong.
  // - The built-in resume policies only count failures, they return
  //   `kContinue` for a permanent error such as `PERMISSION_DENIED` too, and
  //   leave it to the retry loop inside `make_stream_` to give up on it.
  //
  // Capture the diagnostics under the lock, but emit them after releasing it:
  // `read_object_spec_` is guarded by `mu_`, while logging may be arbitrarily
  // slow and must not extend the critical section.
  bool const report =
      kind == ResumeKind::kStreamFailure && !status.ok() &&
      !storage::internal::AsyncStatusTraits::IsPermanentFailure(status);
  std::string const resource =
      report ? RetryLogResource(read_object_spec_.bucket(),
                                read_object_spec_.object())
             : std::string{};
  // The count belongs to the stream, so it reports how many times in a row
  // this reconnection has been attempted. A successful re-open installs a new
  // `ReadStream` and the next failure starts again at one.
  int const attempt = report ? ++it->stream->resume_count : 0;
  // Only the re-open that follows a clean close is silent, and only when the
  // descriptor was given a separate factory for it; see the constructor.
  // Everything else -- this failure, a per-range error, a subsequent stream --
  // reports the retries it makes while reconnecting.
  OpenStreamFactory const* factory = &make_stream_;
  if (status.ok() && make_clean_resume_stream_) {
    factory = &make_clean_resume_stream_;
  }
  lk.unlock();
  if (cancel_timer.valid()) cancel_timer.cancel();
  if (report) LogTransientRetry("Open/resume", resource, status, attempt);
  TrackPendingOpen(
      (*factory)(std::move(request)),
      [read_stream, current_stream](ObjectDescriptorImpl& self,
                                    StatusOr<OpenStreamResult> result) {
        self.OnResume(read_stream, current_stream, std::move(result));
      });
}

void ObjectDescriptorImpl::OnResume(
    std::shared_ptr<ReadStream> const& old_read_stream,
    std::shared_ptr<OpenStream> const& old_stream,
    StatusOr<OpenStreamResult> result) {
  // `OnFinish()` discards the failure if the descriptor was cancelled.
  if (!result) {
    return OnFinish(old_read_stream, old_stream, std::move(result).status());
  }
  std::unique_lock<std::mutex> lk(mu_);
  // Discard resume responses if cancelled or if the stream entry was removed or
  // already replaced.
  auto it = stream_manager_->Find(old_read_stream);
  if (cancelled_ || it == stream_manager_->End() || !it->stream ||
      it->stream->stream != old_stream) {
    lk.unlock();
    CloseUnusedStream(result);
    return;
  }

  // Preserve any Read() range requests that arrived concurrently while the
  // reconnection was in flight.
  google::storage::v2::BidiReadObjectRequest queued_request =
      std::move(it->stream->next_request);
  int const prev_backoff_level = it->stream->stall_backoff_level;
  std::uint64_t const prev_slow_epoch = it->stream->slow_epoch;
  std::int64_t const prev_clean_bytes = it->stream->clean_bytes;
  auto prev_range_epochs = std::move(it->stream->range_epoch_at_add);

  // Replace the old stream with the new stream and preserve the existing
  // resume policy so failure budgets and error counts are maintained across
  // reconnects.
  std::shared_ptr<ReadStream> new_read_stream = std::make_shared<ReadStream>(
      std::move(result->stream), std::move(it->stream->resume_policy));
  new_read_stream->resume_policy->OnStartSuccess();
  new_read_stream->write_pending = false;
  new_read_stream->read_pending = false;
  new_read_stream->resuming = false;
  if (clock_) {
    new_read_stream->last_progress = clock_->Now();
  }
  new_read_stream->stall_backoff_level = prev_backoff_level;
  new_read_stream->slow_epoch = prev_slow_epoch;
  new_read_stream->clean_bytes = prev_clean_bytes;
  new_read_stream->range_epoch_at_add = std::move(prev_range_epochs);
  new_read_stream->next_request = std::move(queued_request);

  it->stream = new_read_stream;
  std::shared_ptr<OpenStream> new_stream = new_read_stream->stream;

  // TODO(#15105) - this should be done without release the lock.
  // Flush any queued range requests onto the newly active stream.
  Flush(std::move(lk), new_read_stream);
  // Process the first response received during stream establishment.
  OnRead(new_read_stream, new_stream, std::move(result->first_response));
}

ObjectDescriptorImpl::ResumeKind ObjectDescriptorImpl::ClassifyFinish(
    std::shared_ptr<ReadStream> const& read_stream, Status const& status,
    google::rpc::Status const& proto_status) {
  std::unique_lock<std::mutex> lk(mu_);
  if (cancelled_) return ResumeKind::kNo;
  auto it = stream_manager_->Find(read_stream);
  if (it == stream_manager_->End() || !it->stream) return ResumeKind::kNo;
  for (auto const& any : proto_status.details()) {
    auto error = google::storage::v2::BidiReadObjectError{};
    if (!any.UnpackTo(&error)) continue;

    std::vector<std::pair<std::int64_t, Status>> notify;
    for (auto const& re : error.read_range_errors()) {
      if (it->active_ranges.count(re.read_id()) != 0) {
        notify.emplace_back(re.read_id(), MakeStatusFromRpcError(re.status()));
      }
    }
    if (notify.empty()) continue;

    auto copy = it->active_ranges;
    lk.unlock();
    for (auto const& p : notify) {
      auto l = copy.find(p.first);
      if (l != copy.end()) l->second->OnFinish(p.second);
    }
    lk.lock();
    // Note the resume policy is not consulted on this path: the ranges named
    // in the error have been completed with their own status, and the stream
    // is re-opened only to carry the ones that are left.
    if (cancelled_) return ResumeKind::kRangeError;
    auto it_curr = stream_manager_->Find(read_stream);
    if (it_curr == stream_manager_->End() || !it_curr->stream) {
      return ResumeKind::kRangeError;
    }
    it_curr->stream->stall_recovery_triggered = false;
    it_curr->stream->stall_recovery_resuming = false;
    stream_manager_->CleanupDoneRanges(it_curr);
    if (clock_) {
      for (auto e = it_curr->stream->range_epoch_at_add.begin();
           e != it_curr->stream->range_epoch_at_add.end();) {
        if (it_curr->active_ranges.count(e->first) == 0) {
          it_curr->stream->range_sent_at.erase(e->first);
          e = it_curr->stream->range_epoch_at_add.erase(e);
        } else {
          ++e;
        }
      }
    }
    return ResumeKind::kRangeError;
  }
  bool const was_stall_resume =
      std::exchange(it->stream->stall_recovery_resuming, false);
  // Nudge the bucket's `DynamicDelay` upward on backend overload signals
  // (`RESOURCE_EXHAUSTED` on any stream finish, or `UNAVAILABLE` during a
  // stall-recovery re-open) without letting routine unrelated `UNAVAILABLE`
  // transport resets suppress stall recovery.
  std::shared_ptr<DynamicDelay> increase_delay;
  if (bucket_delay_ &&
      (status.code() == StatusCode::kResourceExhausted ||
       (was_stall_resume && status.code() == StatusCode::kUnavailable))) {
    increase_delay = bucket_delay_;
  }
  ResumeKind result = ResumeKind::kNo;
  if (was_stall_resume) {
    // Stall-recovery re-open already exhausted its own retry loop; do not fall
    // through to `resume_policy->OnFinish()` (which under
    // `StopOnConsecutiveErrorsResumePolicy` would still return `kContinue` and
    // launch a duplicate retry loop).
    result = ResumeKind::kNo;
  } else if (it->stream->stall_recovery_triggered) {
    // This stream finished because active stall recovery intentionally
    // cancelled it. Consume the flag once and resume to re-request the
    // remaining unread bytes on a fresh stream, declining futile re-opens if a
    // permanent non-cancellation error raced with cancellation. Active stall
    // recovery is bounded by its own 3-level backoff ladder and intentionally
    // does not consume `ResumePolicy` error budget.
    it->stream->stall_recovery_triggered = false;
    if (!status.ok() && status.code() != StatusCode::kCancelled &&
        storage::internal::AsyncStatusTraits::IsPermanentFailure(status)) {
      result = ResumeKind::kNo;
    } else {
      result = ResumeKind::kStallRecovery;
    }
  } else if (it->stream->resume_policy->OnFinish(status) ==
             storage::ResumePolicy::kContinue) {
    // Pass the original status directly to the resume policy without rewriting
    // status codes (such as StatusCode::kCancelled).
    result = ResumeKind::kStreamFailure;
  }
  lk.unlock();
  if (increase_delay) increase_delay->Increase();
  return result;
}

std::chrono::milliseconds ObjectDescriptorImpl::BucketDelay() const {
  if (!bucket_delay_) return active_stall_timeout_;
  return bucket_delay_->Value(active_stall_timeout_);
}

std::optional<std::chrono::milliseconds>
ObjectDescriptorImpl::EffectiveStallTimeoutLocked(
    ReadStream const& read_stream) const {
  if (!StallRecoveryEnabled() ||
      read_stream.stall_backoff_level >= kMaxStallBackoffLevel) {
    return std::nullopt;
  }
  auto const base = BucketDelay();
  auto const shift = read_stream.stall_backoff_level;
  auto const max_ms = (std::chrono::milliseconds::max)().count();
  auto timeout_ms = base.count();
  if (shift > 0) {
    if (timeout_ms > (max_ms >> shift)) {
      timeout_ms = max_ms;
    } else {
      timeout_ms <<= shift;
    }
  }
  std::chrono::milliseconds const timeout(timeout_ms);
  if (download_stall_timeout_ > std::chrono::milliseconds::zero() &&
      timeout >= download_stall_timeout_) {
    return std::nullopt;
  }
  return timeout;
}

ObjectDescriptorImpl::PendingStallTimer
ObjectDescriptorImpl::PrepareStallTimerLocked(StreamIterator it) {
  if (!it->stream) return {};
  auto const timeout = EffectiveStallTimeoutLocked(*it->stream);
  if (!timeout.has_value()) return {};
  return PrepareStallTimerLocked(it, *timeout);
}

ObjectDescriptorImpl::PendingStallTimer
ObjectDescriptorImpl::PrepareStallTimerLocked(StreamIterator it,
                                              std::chrono::milliseconds delay) {
  if (!StallRecoveryEnabled() || cancelled_ || !it->stream ||
      it->stream->resuming || it->stream->stall_recovery_triggered ||
      it->stream->stall_timer_armed || it->active_ranges.empty()) {
    return {};
  }
  if (!EffectiveStallTimeoutLocked(*it->stream).has_value()) {
    return {};
  }
  if (!it->stream->last_progress.has_value() && clock_) {
    it->stream->last_progress = clock_->Now();
  }
  it->stream->stall_timer_armed = true;
  it->stream->stall_timer_bucket_delay = BucketDelay();
  std::uint64_t const gen = ++it->stream->stall_timer_generation;
  return PendingStallTimer{it->stream, it->stream->stream, gen, delay};
}

google::cloud::future<void> ObjectDescriptorImpl::CancelStallTimerLocked(
    std::shared_ptr<ReadStream> const& read_stream) {
  if (!read_stream) return {};
  read_stream->stall_timer_armed = false;
  ++read_stream->stall_timer_generation;
  return std::move(read_stream->stall_timer);
}

void ObjectDescriptorImpl::ReconcileCompletedRangesLocked(StreamIterator it) {
  if (!clock_ || !it->stream) return;
  auto& epochs = it->stream->range_epoch_at_add;
  if (epochs.empty()) return;
  bool decayed = false;
  for (auto e = epochs.begin(); e != epochs.end();) {
    auto range_it = it->active_ranges.find(e->first);
    if (range_it != it->active_ranges.end() && !range_it->second->IsDone()) {
      ++e;
      continue;
    }
    bool const completed_ok =
        (range_it != it->active_ranges.end()) && range_it->second->IsDoneOk();
    if (completed_ok && !decayed && e->second == it->stream->slow_epoch &&
        it->stream->stall_backoff_level > 0) {
      --it->stream->stall_backoff_level;
      it->stream->clean_bytes = 0;
      decayed = true;
    }
    it->stream->range_sent_at.erase(e->first);
    e = epochs.erase(e);
  }
}

void ObjectDescriptorImpl::ScheduleStallTimer(PendingStallTimer pending) {
  if (!pending.read_stream || !cq_.has_value()) return;
  auto raw_timer = cq_->MakeRelativeTimer(pending.delay);
  if (!raw_timer.valid()) {
    OnStallTimerCancelled(pending.read_stream, pending.stream,
                          pending.generation);
    return;
  }
  bool const synchronous_completion = raw_timer.is_ready();
  auto timer = raw_timer.then(
      [w = WeakFromThis(), rs = pending.read_stream, s = pending.stream,
       gen = pending.generation, synchronous_completion](
          future<StatusOr<std::chrono::system_clock::time_point>> f) {
        if (!f.get().ok()) {
          if (auto self = w.lock()) {
            self->OnStallTimerCancelled(rs, s, gen);
          }
          return;
        }
        if (auto self = w.lock()) {
          self->OnStallTimer(rs, s, gen,
                             /*allow_rearm=*/!synchronous_completion);
        }
      });
  if (!timer.valid()) {
    OnStallTimerCancelled(pending.read_stream, pending.stream,
                          pending.generation);
    return;
  }
  if (timer.is_ready()) return;

  google::cloud::future<void> to_cancel;
  {
    std::unique_lock<std::mutex> lk(mu_);
    auto it = stream_manager_->Find(pending.read_stream);
    if (cancelled_ || it == stream_manager_->End() || !it->stream ||
        it->stream->stream != pending.stream ||
        !it->stream->stall_timer_armed ||
        it->stream->stall_timer_generation != pending.generation) {
      to_cancel = std::move(timer);
    } else {
      to_cancel = std::move(it->stream->stall_timer);
      it->stream->stall_timer = std::move(timer);
    }
  }
  if (to_cancel.valid()) to_cancel.cancel();
}

void ObjectDescriptorImpl::OnStallTimerCancelled(
    std::shared_ptr<ReadStream> const& read_stream,
    std::shared_ptr<OpenStream> const& stream, std::uint64_t generation) {
  google::cloud::future<void> stale_timer;
  {
    std::unique_lock<std::mutex> lk(mu_);
    if (cancelled_) return;
    auto it = stream_manager_->Find(read_stream);
    if (it == stream_manager_->End() || !it->stream ||
        it->stream->stream != stream) {
      return;
    }
    if (it->stream->stall_timer_generation == generation) {
      it->stream->stall_timer_armed = false;
      stale_timer = std::move(it->stream->stall_timer);
    }
  }
}

void ObjectDescriptorImpl::OnStallTimer(
    std::shared_ptr<ReadStream> const& read_stream,
    std::shared_ptr<OpenStream> const& stream, std::uint64_t generation,
    bool allow_rearm) {
  google::cloud::future<void> fired_timer;
  std::unique_lock<std::mutex> lk(mu_);
  if (cancelled_) return;
  auto it = stream_manager_->Find(read_stream);
  if (it == stream_manager_->End() || !it->stream ||
      it->stream->stream != stream) {
    return;
  }
  if (!it->stream->stall_timer_armed ||
      it->stream->stall_timer_generation != generation) {
    return;
  }
  it->stream->stall_timer_armed = false;
  fired_timer = std::move(it->stream->stall_timer);
  if (it->stream->resuming || it->stream->stall_recovery_triggered ||
      it->active_ranges.empty()) {
    return;
  }
  auto const effective_timeout = EffectiveStallTimeoutLocked(*it->stream);
  if (!effective_timeout.has_value()) {
    return;
  }
  // If no gRPC `Read()` is currently outstanding, the stream is delivering data
  // to an inline application continuation rather than waiting on GCS. Re-arm
  // instead of cancelling a healthy stream due to a slow consumer.
  if (!it->stream->read_pending) {
    if (!allow_rearm) return;
    auto pending = PrepareStallTimerLocked(it, *effective_timeout);
    lk.unlock();
    ScheduleStallTimer(std::move(pending));
    return;
  }

  auto const now = clock_->Now();
  auto const elapsed =
      it->stream->last_progress.has_value()
          ? (now - *it->stream->last_progress)
          : google::cloud::internal::SteadyClock::duration::zero();
  if (elapsed < *effective_timeout) {
    if (!allow_rearm) return;
    auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
        *effective_timeout - elapsed);
    if (remaining < std::chrono::milliseconds(1)) {
      remaining = std::chrono::milliseconds(1);
    }
    auto pending = PrepareStallTimerLocked(it, remaining);
    lk.unlock();
    ScheduleStallTimer(std::move(pending));
    return;
  }

  it->stream->stall_recovery_triggered = true;
  int const new_level = ++it->stream->stall_backoff_level;
  ++it->stream->slow_epoch;
  it->stream->clean_bytes = 0;
  // Drop pending TTFB stamps so cancelled ranges contribute only to
  // `IncreaseIfAtMost()` rather than double-counting if resumed.
  it->stream->range_sent_at.clear();
  auto const armed_bucket_delay = it->stream->stall_timer_bucket_delay;
  auto current_stream = it->stream->stream;
  auto bucket_delay = bucket_delay_;
  auto const elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count();
  auto const active_ranges_count = it->active_ranges.size();
  std::string const resource =
      RetryLogResource(read_object_spec_.bucket(), read_object_spec_.object());
  lk.unlock();

  if (bucket_delay) bucket_delay->IncreaseIfAtMost(armed_bucket_delay);
  GCP_LOG(WARNING) << "[gcs-stall-recovery] cancelling stalled BiDi stream"
                   << " (backoff_level=" << new_level
                   << (new_level >= kMaxStallBackoffLevel ? " [disarmed]" : "")
                   << ", elapsed_ms=" << elapsed_ms
                   << ", timeout_ms=" << effective_timeout->count()
                   << ", active_ranges=" << active_ranges_count
                   << ", resource=" << resource << ")";
  current_stream->Cancel();
}

std::size_t ObjectDescriptorImpl::StreamSize() const {
  std::scoped_lock<std::mutex> lk(mu_);
  return stream_manager_->Size();
}

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
