#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "ha/common/redis/redis_connection.h"
#include "metadata_store.h"  // StandbyObjectEntry, StandbySegmentInfo
#include "types.h"           // ErrorCode

struct redisContext;

namespace mooncake {

namespace eviction {
// Batched eviction-mirror mutation types, owned by the eviction batcher.
enum class BatchOpResult : uint8_t;
struct BatchMutation;
}  // namespace eviction

// Redis mirror of the master's object table + segment registry that rebuilds
// in-memory metadata on leader failover (snapshot/oplog off). Driven by
// MOONCAKE_ENABLE_REDIS_RECOVERY; kept strongly consistent via write-ahead
// gates. The store exists only for that backup/restore: StartLeaderEpoch()
// must succeed before the master serves, so every write is fenced and no
// mutation path carries an unfenced fallback.
class MasterMetaRedisStore {
   public:
    struct Config {
        std::string connstring;     // empty => store disabled
        std::string ns;             // key namespace, = cluster_id
        int pscan_shards = 0;       // >1 => concurrent PSCAN recovery
        size_t num_buckets = 1024;  // MUST match MasterService shard count
        // Number of Redis connections writes are striped across (keyed by
        // object bucket). <=1 => a single connection (legacy behavior). >1 lets
        // a sharded Redis / proxy process writes to different buckets in
        // parallel instead of serializing them all on one connection.
        int write_conns = 0;
        // A writer waits at most this long for queue space before the mirror
        // rejects the write. 0 = fail fast (retryable rejection).
        size_t queue_wait_ms = 0;
        // Per-connection job queue depth; reaching it rejects new writes.
        size_t queue_limit = 1024;
    };

    explicit MasterMetaRedisStore(Config config);
    ~MasterMetaRedisStore();

    // Enabled iff a connstring was supplied. The master expresses the single
    // switch MOONCAKE_ENABLE_REDIS_RECOVERY by only constructing this store
    // with a non-empty connstring.
    bool Enabled() const { return !config_.connstring.empty(); }

    // ---- write side (caller already holds the shard lock) ----
    // `value` is the struct_pack(MetadataPayload) blob, stored opaque and
    // decoded back on recovery. Returns true on success (or when disabled) and
    // false on HSET failure, so the caller can gate its write-ahead commit.
    // unexpected(UNAVAILABLE_IN_CURRENT_STATUS) means the write was rejected
    // because the Redis queue is full (or the store is stopping): nothing was
    // written and the caller should retry rather than roll back.
    tl::expected<bool, ErrorCode> PutObject(size_t bucket,
                                            std::string_view tenant_id,
                                            std::string_view key,
                                            std::string_view value);
    // Returns true on success (or when the store is disabled -> no-op; note HDEL
    // of an absent field is still success) and false only on a Redis error, so a
    // delete path can gate the in-memory removal on the Redis HDEL.
    // unexpected(UNAVAILABLE_IN_CURRENT_STATUS) means the delete was rejected
    // by a full queue and must be retried.
    tl::expected<bool, ErrorCode> DelObject(size_t bucket,
                                            std::string_view tenant_id,
                                            std::string_view key);
    // One extra hash write pipelined with the object mirror entry (e.g. a shard
    // allocator ledger record), so a key costs one network round trip.
    struct HSetCmd {
        std::string hash_key;
        std::string field;
        std::string value;
    };
    // Write `extra` first and the object entry last: a pipeline that dies
    // midway leaves at most orphan ledger records, never an object whose
    // extents are missing. unexpected(UNAVAILABLE_IN_CURRENT_STATUS) means
    // the batch was rejected by a full queue and nothing was written.
    tl::expected<bool, ErrorCode> PutObjectAndHashes(
        size_t bucket, std::string_view tenant_id, std::string_view key,
        std::string_view payload, const std::vector<HSetCmd>& extra);
    // Returns true on success (or when disabled -> no-op), false on HSET
    // failure, so the caller can gate mount success on the segment being
    // mirrored (symmetric to PutObject's write-ahead gate).
    tl::expected<bool, ErrorCode> PutSegment(const StandbySegmentInfo& segment);
    // Returns true on success (or when disabled -> no-op), false on HDEL
    // failure, so unmount can retry while the segment is still in memory.
    tl::expected<bool, ErrorCode> DelSegment(std::string_view transport_endpoint);
    // Number of write connections (route space). A batch must contain
    // mutations for one route so it can be sent as a single pipeline on that
    // connection.
    size_t RouteCount() const;
    // Apply mutations as one pipeline on the route's connection. Returns one
    // result per mutation. A queue rejection is reported as
    // unexpected(UNAVAILABLE_IN_CURRENT_STATUS) and a connection/append
    // failure as unexpected(PERSISTENT_FAIL); in both cases nothing can be
    // assumed written.
    tl::expected<std::vector<eviction::BatchOpResult>, ErrorCode> ApplyBatch(
        size_t route, const std::vector<eviction::BatchMutation>& mutations);
    // Generic hash write primitives routed by `route` (an object bucket or a
    // DFS shard index). The allocator ledger uses the same store instance as
    // the object mirror, so both share connections, queue policy and fence.
    tl::expected<bool, ErrorCode> HSet(size_t route, std::string_view hash_key,
                                       std::string_view field,
                                       std::string_view value);
    tl::expected<bool, ErrorCode> HDel(size_t route, std::string_view hash_key,
                                       std::string_view field);
    // Delete many fields of one hash with a single fenced command. Used by DFS
    // eviction to retire a whole round's shard ledger records in one round
    // trip per shard instead of one per extent. Returns true on success (or
    // when disabled); false on a Redis error or a stale leader fence.
    tl::expected<bool, ErrorCode> HDelFields(
        size_t route, std::string_view hash_key,
        const std::vector<std::string>& fields);
    // Key namespace (= cluster id) and connection string; the allocator's
    // startup restore scan uses the same store settings.
    const std::string& Namespace() const { return config_.ns; }
    const std::string& Connstring() const { return config_.connstring; }

    // Claim a new leader epoch (`INCR <ns>:epoch`) and stamp it into every
    // object bucket, the segment hash, and (via the allocator) every oth shard
    // hash. Must succeed before the master serves; afterwards a stale leader's
    // writes are rejected by the per-hash fence.
    bool StartLeaderEpoch();
    // Stamp the epoch claimed by StartLeaderEpoch() into allocator-owned
    // hashes (the DFS shard hashes). Uses its own connection; no-op when the
    // store is disabled or no epoch was claimed.
    tl::expected<void, ErrorCode> StampLeaderEpoch(
        const std::vector<std::string>& hashes);
    uint64_t Epoch() const { return fence_epoch_; }
    bool FenceLost() const {
        return fence_lost_.load(std::memory_order_relaxed);
    }

    // ---- read side (leader promotion) ----
    tl::expected<std::vector<StandbyObjectEntry>, ErrorCode> RecoverObjects();
    tl::expected<std::vector<StandbySegmentInfo>, ErrorCode> RecoverSegments();

    // ---- key/field codec (public for unit tests) ----
    // field = hex4(tenant.size()) + tenant + key  (fixed-length prefix keeps it
    // binary-safe and collision-free for arbitrary key bytes).
    static std::string EncodeField(std::string_view tenant_id,
                                   std::string_view key);
    static bool DecodeField(std::string_view field, std::string& tenant_id,
                            std::string& key);
    std::string ObjHashPrefix() const;             // "<ns>:obj:"
    std::string ObjHashKey(size_t bucket) const;   // "<ns>:obj:<bucket>"
    std::string SegHashKey() const;                // "<ns>:seg"
    int ParseBucketFromHashKey(std::string_view hash_key) const;

   private:
    static std::string FormatBucket(size_t bucket, size_t num_buckets);
    std::string EpochKey() const;  // "<ns>:epoch"

    // Per-slot actor: one dedicated I/O thread owns one hiredis context. Callers
    // enqueue a job and wait on its promise, so the queue mutex never covers a
    // network RTT. Per-slot FIFO keeps the old per-connection ordering: a key
    // always maps to the same bucket, hence the same slot and actor.
    struct ConnSlot;
    struct Job {
        std::function<bool(ConnSlot&)> run;
        std::promise<bool> done;
    };
    struct ConnSlot {
        std::mutex mutex;
        std::condition_variable work_cv;
        std::condition_variable space_cv;
        std::deque<Job> queue;
        std::thread worker;
        bool stopping = false;
        // Actor-only after construction; no other thread touches ctx.
        ha::common::redis::RedisContextPtr ctx;
    };

#ifdef STORE_USE_REDIS
    ConnSlot& SlotForBucket(size_t bucket) const {
        return *conns_[bucket % conns_.size()];
    }
    // Queue one job on its slot and wait for the actor's result.
    tl::expected<bool, ErrorCode> Submit(ConnSlot& slot,
                                         std::function<bool(ConnSlot&)> job);
    void ActorLoop(ConnSlot& slot);
    bool EnsureConnectedLocked(ConnSlot& slot);  // actor thread only
    bool HSet(ConnSlot& slot, std::string_view hash_key, std::string_view field,
              std::string_view value);
    bool HDel(ConnSlot& slot, std::string_view hash_key,
              std::string_view field);
    bool DoPutObjectAndHashes(ConnSlot& slot, size_t bucket,
                              std::string_view tenant_id, std::string_view key,
                              std::string_view payload,
                              const std::vector<HSetCmd>& extra);
    bool DoApplyBatch(ConnSlot& slot,
                      const std::vector<eviction::BatchMutation>& mutations,
                      std::vector<eviction::BatchOpResult>& results);
    tl::expected<std::vector<StandbyObjectEntry>, ErrorCode>
    RecoverObjectsConcurrent(int num_pshards);
    tl::expected<uint64_t, ErrorCode> RecoverOneObjectHash(
        redisContext* ctx, const std::string& hash_key,
        std::vector<StandbyObjectEntry>& out);
#endif

    Config config_;
    std::vector<std::unique_ptr<ConnSlot>> conns_;
    // Set once by StartLeaderEpoch() before serving; actor threads read it
    // afterwards without further synchronization.
    uint64_t fence_epoch_ = 0;
    std::atomic<bool> fence_lost_{false};
};

}  // namespace mooncake
