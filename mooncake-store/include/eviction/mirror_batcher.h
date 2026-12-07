#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

class MasterMetaRedisStore;

namespace eviction {

// Result of one mutation in a batched eviction-mirror pipeline.
enum class BatchOpResult : uint8_t {
    kApplied,
    kSkipped,  // expectation changed: a live writer already published
    kFailed,
};

// One eviction-mirror mutation applied on the same connection as its hash
// bucket. `is_delete` maps to a fenced HDEL, otherwise a fenced HSET of the
// post-eviction replica set.
struct BatchMutation {
    bool is_delete = false;
    // When set, the field must still hold `expect_value` for the mutation
    // to apply (live key wins otherwise).
    bool has_expect = false;
    std::string hash_key;
    std::string field;
    std::string value;
    std::string expect_value;
};

// Batches the Redis mirror mutations produced by memory eviction.
//
// The eviction reclaimer computes the post-eviction replica set and calls
// Submit(); the returned future completes after the mutation's batch has been
// applied to Redis. The reclaimer only releases memory after that future
// turns true, so the existing write-ahead ordering is preserved: Redis never
// lags behind a freed memory replica.
//
// Mutations are striped by Redis write route (the store's connection index)
// and drained by flush threads, each batch taking one pipeline round trip.
// The queue is bounded; Submit waits up to `queue_wait_ms` for space and then
// reports UNAVAILABLE_IN_CURRENT_STATUS so the eviction round can stop and
// retry later instead of stalling a key lock.
class MirrorBatcher {
   public:
    struct Config {
        size_t batch_size = 256;
        size_t queue_limit = 65536;
        int queue_wait_ms = 10;
        int flush_threads = 8;
        int linger_us = 200;
        size_t routes = 8;
    };

    MirrorBatcher(MasterMetaRedisStore* store, Config config);
    ~MirrorBatcher();

    MirrorBatcher(const MirrorBatcher&) = delete;
    MirrorBatcher& operator=(const MirrorBatcher&) = delete;

    // Enqueue one mutation and return immediately; `done` runs on a flusher
    // thread once its batch's Redis result is known (kApplied/kSkipped/
    // kFailed). The caller must keep the replicas in memory until `done`
    // reports kApplied. unexpected(UNAVAILABLE_IN_CURRENT_STATUS) means the
    // bounded queue stayed full for queue_wait_ms and nothing was enqueued.
    using Completion =
        std::function<void(BatchOpResult)>;
    tl::expected<void, ErrorCode> Submit(
        size_t route, BatchMutation mutation,
        Completion done);

    // Shard a mutation by its object bucket. Batches are formed per shard;
    // the shard is also the store connection index used for the pipeline, so
    // it must stay below the store's write pool size.
    size_t RouteForBucket(size_t bucket) const {
        return route_count_ == 0 ? 0 : bucket % route_count_;
    }

   private:
    struct Entry {
        Entry() = default;
        Entry(Entry&&) noexcept = default;
        Entry& operator=(Entry&&) noexcept = default;
        Entry(const Entry&) = delete;
        Entry& operator=(const Entry&) = delete;
        BatchMutation mutation;
        Completion done;
    };
    struct RouteQueue {
        RouteQueue() = default;
        RouteQueue(RouteQueue&&) noexcept = default;
        RouteQueue& operator=(RouteQueue&&) noexcept = default;
        RouteQueue(const RouteQueue&) = delete;
        RouteQueue& operator=(const RouteQueue&) = delete;
        std::deque<Entry> entries;
        bool ready = false;
    };

    void FlushLoop();
    void FailRemaining();

    MasterMetaRedisStore* store_;
    Config config_;
    size_t route_count_;

    mutable std::mutex mutex_;
    std::condition_variable work_cv_;
    std::condition_variable space_cv_;
    std::vector<RouteQueue> routes_;
    std::deque<size_t> ready_;
    size_t pending_ = 0;
    bool stopping_ = false;
    std::vector<std::thread> flushers_;
};

}  // namespace eviction
}  // namespace mooncake
