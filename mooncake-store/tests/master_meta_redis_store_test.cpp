// Unit tests for MasterMetaRedisStore's pure key/field codec and hash-key
// builders (no Redis required). The put/recover round-trip against live Redis
// is covered by an integration test, mirroring dfs_redis_recovery_test.cpp.
#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "eviction/mirror_batcher.h"
#include "ha/kv/master_meta_redis_store.h"

namespace mooncake {
namespace {

bool Mirrored(const tl::expected<bool, ErrorCode>& result) {
    return result && result.value();
}

MasterMetaRedisStore MakeStore(const std::string& ns, size_t num_buckets) {
    MasterMetaRedisStore::Config cfg;
    cfg.ns = ns;
    cfg.num_buckets = num_buckets;
    // connstring stays empty (store disabled): the constructor never connects,
    // so this is safe to build in a unit test.
    return MasterMetaRedisStore(std::move(cfg));
}

TEST(MasterMetaRedisStoreCodec, EncodeDecodeRoundTrip) {
    struct Case {
        std::string tenant;
        std::string key;
    };
    const std::string binary_key = std::string("k\x00:\x01/end", 8);
    const Case cases[] = {
        {"default", "simple/key"},
        {"", "empty-tenant-key"},
        {"tenant-1", ""},
        {"t", binary_key},          // key with embedded NUL and ':'
        {"tenant:with:colons", "a:b:c"},
    };
    for (const auto& c : cases) {
        const std::string field =
            MasterMetaRedisStore::EncodeField(c.tenant, c.key);
        std::string tenant_out;
        std::string key_out;
        ASSERT_TRUE(MasterMetaRedisStore::DecodeField(field, tenant_out,
                                                      key_out))
            << "tenant=" << c.tenant;
        EXPECT_EQ(tenant_out, c.tenant);
        EXPECT_EQ(key_out, c.key);
    }
}

TEST(MasterMetaRedisStoreCodec, DecodeRejectsShortField) {
    std::string tenant_out;
    std::string key_out;
    EXPECT_FALSE(MasterMetaRedisStore::DecodeField("abc", tenant_out, key_out));
    // 4-hex length says 5 bytes of tenant but only 2 remain.
    EXPECT_FALSE(
        MasterMetaRedisStore::DecodeField("0005ab", tenant_out, key_out));
    // Non-hex length prefix.
    EXPECT_FALSE(
        MasterMetaRedisStore::DecodeField("zzzzkey", tenant_out, key_out));
}

TEST(MasterMetaRedisStoreKeys, ObjHashKeyRoundTripsThroughParse) {
    auto store = MakeStore("mc1", 1024);
    EXPECT_EQ(store.ObjHashPrefix(), "mc1:obj:");
    EXPECT_EQ(store.ObjHashKey(7), "mc1:obj:0007");  // width 4 for 1024 buckets
    EXPECT_EQ(store.ObjHashKey(1023), "mc1:obj:1023");
    for (size_t b : {size_t{0}, size_t{7}, size_t{512}, size_t{1023}}) {
        EXPECT_EQ(store.ParseBucketFromHashKey(store.ObjHashKey(b)),
                  static_cast<int>(b));
    }
}

TEST(MasterMetaRedisStoreKeys, ParseRejectsForeignAndOutOfRange) {
    auto store = MakeStore("mc1", 1024);
    EXPECT_EQ(store.ParseBucketFromHashKey("mc1:seg"), -1);
    EXPECT_EQ(store.ParseBucketFromHashKey("other:obj:0007"), -1);
    EXPECT_EQ(store.ParseBucketFromHashKey("mc1:obj:"), -1);
    EXPECT_EQ(store.ParseBucketFromHashKey("mc1:obj:abcd"), -1);
    EXPECT_EQ(store.ParseBucketFromHashKey("mc1:obj:1024"), -1);  // >= num_buckets
}

TEST(MasterMetaRedisStoreKeys, EmptyNamespaceOmitsPrefix) {
    auto store = MakeStore("", 1024);
    EXPECT_EQ(store.ObjHashPrefix(), "obj:");
    EXPECT_EQ(store.ObjHashKey(3), "obj:0003");
    EXPECT_EQ(store.SegHashKey(), "seg");
    EXPECT_EQ(store.ParseBucketFromHashKey("obj:0003"), 3);
}

TEST(MasterMetaRedisStoreKeys, SegHashKeyIsNamespaced) {
    auto store = MakeStore("mc1", 1024);
    EXPECT_EQ(store.SegHashKey(), "mc1:seg");
}

// Opt-in smoke test for the per-slot actor path. Set
// MOONCAKE_META_REDIS_TEST_CONNSTRING (e.g. redis://127.0.0.1:6380) to run.
TEST(MasterMetaRedisStoreLive, ConcurrentActorsKeepEveryWrite) {
    const char* connstring = std::getenv("MOONCAKE_META_REDIS_TEST_CONNSTRING");
    if (connstring == nullptr || *connstring == '\0') {
        GTEST_SKIP() << "MOONCAKE_META_REDIS_TEST_CONNSTRING is not set";
    }

    MasterMetaRedisStore::Config cfg;
    cfg.connstring = connstring;
    cfg.ns = "actor-smoke-" +
             std::to_string(std::chrono::system_clock::now()
                                .time_since_epoch()
                                .count());
    cfg.num_buckets = 64;
    cfg.write_conns = 4;
    MasterMetaRedisStore store(std::move(cfg));
    // The store only serves the metadata backup, which always fences writes.
    ASSERT_TRUE(store.StartLeaderEpoch());

    constexpr int kThreads = 8;
    constexpr int kKeysPerThread = 200;
    const std::string tenant = "default";
    std::atomic<int> succeeded{0};
    std::atomic<int> failed{0};

    std::vector<std::thread> writers;
    writers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        writers.emplace_back([&store, t, &tenant, &succeeded, &failed] {
            for (int i = 0; i < kKeysPerThread; ++i) {
                const size_t bucket =
                    static_cast<size_t>(t * kKeysPerThread + i) % 64;
                const std::string key =
                    "actor-" + std::to_string(t) + "-" + std::to_string(i);
                if (Mirrored(store.PutObject(bucket, tenant, key,
                                             "payload"))) {
                    succeeded.fetch_add(1, std::memory_order_relaxed);
                } else {
                    failed.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    for (auto& writer : writers) writer.join();

    EXPECT_EQ(failed.load(), 0);
    EXPECT_EQ(succeeded.load(), kThreads * kKeysPerThread);

    for (size_t bucket = 0; bucket < 64; ++bucket) {
        for (int t = 0; t < kThreads; ++t) {
            for (int i = 0; i < kKeysPerThread; ++i) {
                if (static_cast<size_t>(t * kKeysPerThread + i) % 64 != bucket) {
                    continue;
                }
                EXPECT_TRUE(Mirrored(store.DelObject(
                    bucket, tenant,
                    "actor-" + std::to_string(t) + "-" + std::to_string(i))));
            }
        }
    }
}

// A saturated write queue must reject new mirror writes instead of blocking
// the caller forever. A listener that accepts but never replies keeps the
// actor's first command blocked, so the queue fills deterministically.
// The batched eviction path sends one fenced pipeline per write route. A
// stale leader must see every mutation in the batch rejected, exactly like the
// single-object path.
TEST(MasterMetaRedisStoreLive, ApplyBatchHonorsFence) {
    const char* connstring = std::getenv("MOONCAKE_META_REDIS_TEST_CONNSTRING");
    if (connstring == nullptr || *connstring == '\0') {
        GTEST_SKIP() << "MOONCAKE_META_REDIS_TEST_CONNSTRING is not set";
    }
    const std::string ns = "batch-live-" +
                           std::to_string(std::chrono::system_clock::now()
                                              .time_since_epoch()
                                              .count());
    auto make_store = [&]() {
        MasterMetaRedisStore::Config cfg;
        cfg.connstring = connstring;
        cfg.ns = ns;
        cfg.num_buckets = 32;
        cfg.write_conns = 2;
        return std::make_unique<MasterMetaRedisStore>(std::move(cfg));
    };
    auto stale = make_store();
    auto fresh = make_store();
    ASSERT_TRUE(stale->StartLeaderEpoch());
    ASSERT_TRUE(fresh->StartLeaderEpoch());

    auto batch = [&](const std::string& suffix) {
        std::vector<eviction::BatchMutation> mutations;
        for (int i = 0; i < 4; ++i) {
            eviction::BatchMutation mutation;
            mutation.hash_key = stale->ObjHashKey(3);
            mutation.field = MasterMetaRedisStore::EncodeField(
                "default", "k-" + suffix + "-" + std::to_string(i));
            mutation.value = "payload-" + suffix;
            mutations.push_back(std::move(mutation));
        }
        eviction::BatchMutation del;
        del.is_delete = true;
        del.hash_key = stale->ObjHashKey(3);
        del.field = MasterMetaRedisStore::EncodeField("default",
                                                      "gone-" + suffix);
        mutations.push_back(std::move(del));
        return mutations;
    };

    const size_t route = 3 % stale->RouteCount();
    ASSERT_LT(route, stale->RouteCount());
    auto stale_results = stale->ApplyBatch(route, batch("stale"));
    ASSERT_TRUE(stale_results.has_value());
    EXPECT_EQ(stale_results->size(), 5u);
    for (auto result : *stale_results) {
        EXPECT_EQ(result, eviction::BatchOpResult::kFailed);
    }
    EXPECT_TRUE(stale->FenceLost());

    auto fresh_results = fresh->ApplyBatch(3 % fresh->RouteCount(),
                                           batch("fresh"));
    ASSERT_TRUE(fresh_results.has_value());
    EXPECT_EQ(fresh_results->size(), 5u);
    for (auto result : *fresh_results) {
        EXPECT_EQ(result, eviction::BatchOpResult::kApplied);
    }
}

// A batched eviction mutation only overwrites the state it captured. A live
// writer that already published a newer value makes it a skipped no-op, so an
// asynchronous eviction can never clobber a PutEnd that landed meanwhile.
TEST(MasterMetaRedisStoreLive, ApplyBatchCompareAndSetKeepsLiveValue) {
    const char* connstring = std::getenv("MOONCAKE_META_REDIS_TEST_CONNSTRING");
    if (connstring == nullptr || *connstring == '\0') {
        GTEST_SKIP() << "MOONCAKE_META_REDIS_TEST_CONNSTRING is not set";
    }
    MasterMetaRedisStore::Config cfg;
    cfg.connstring = connstring;
    cfg.ns = "batch-cas-" +
             std::to_string(std::chrono::system_clock::now()
                                .time_since_epoch()
                                .count());
    cfg.num_buckets = 8;
    cfg.write_conns = 1;
    MasterMetaRedisStore store(std::move(cfg));
    ASSERT_TRUE(store.StartLeaderEpoch());

    const std::string tenant = "default";
    const std::string key = "cas-key";
    constexpr size_t kBucket = 3;
    const size_t route = kBucket % store.RouteCount();
    const std::string field = MasterMetaRedisStore::EncodeField(tenant, key);
    auto put = [&](std::string_view value) {
        ASSERT_TRUE(
            store.PutObject(kBucket, tenant, key, value).value());
    };
    auto mutate = [&](bool is_delete, std::string_view expect,
                      std::string_view value) {
        eviction::BatchMutation mutation;
        mutation.hash_key = store.ObjHashKey(kBucket);
        mutation.field = field;
        mutation.is_delete = is_delete;
        mutation.has_expect = true;
        mutation.expect_value = expect;
        mutation.value = value;
        return store.ApplyBatch(route, {mutation});
    };

    put("v1");
    // Matching expectation: the eviction applies.
    auto applied = mutate(false, "v1", "v2");
    ASSERT_TRUE(applied.has_value());
    ASSERT_EQ(applied->size(), 1u);
    EXPECT_EQ((*applied)[0], eviction::BatchOpResult::kApplied);

    // Stale expectation (a live writer moved the field to v2): skipped.
    auto skipped = mutate(false, "v1", "v3");
    ASSERT_TRUE(skipped.has_value());
    EXPECT_EQ((*skipped)[0], eviction::BatchOpResult::kSkipped);

    // Delete with the current expectation applies.
    auto deleted = mutate(true, "v2", "");
    ASSERT_TRUE(deleted.has_value());
    EXPECT_EQ((*deleted)[0], eviction::BatchOpResult::kApplied);
}

TEST(MasterMetaRedisStoreQueue, RejectsInsteadOfBlockingWhenFull) {
    const int server = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(server, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    ASSERT_EQ(0, ::bind(server, reinterpret_cast<sockaddr*>(&addr),
                        sizeof(addr)));
    ASSERT_EQ(0, ::listen(server, 16));
    socklen_t len = sizeof(addr);
    ASSERT_EQ(0, ::getsockname(server, reinterpret_cast<sockaddr*>(&addr),
                               &len));
    const int port = ntohs(addr.sin_port);

    setenv("MC_REDIS_COMMAND_TIMEOUT_MS", "1500", 1);
    MasterMetaRedisStore::Config cfg;
    cfg.connstring = "redis://127.0.0.1:" + std::to_string(port);
    cfg.ns = "queue-test";
    cfg.num_buckets = 64;
    cfg.queue_limit = 1;
    MasterMetaRedisStore store(std::move(cfg));

    std::atomic<int> rejected{0};
    std::atomic<int> completed{0};
    std::vector<std::thread> writers;
    for (int i = 0; i < 6; ++i) {
        writers.emplace_back([&store, &rejected, &completed] {
            auto result = store.PutObject(0, "tenant", "key", "payload");
            if (!result) {
                rejected.fetch_add(1);
            } else {
                completed.fetch_add(1);
            }
        });
    }
    for (auto& writer : writers) writer.join();

    EXPECT_GE(rejected.load(), 1);
    // The store destructor joins the actor after its command timeout.
    ::close(server);
    unsetenv("MC_REDIS_COMMAND_TIMEOUT_MS");
}

// A stale leader must not be able to mutate the mirror after a newer leader
// has claimed the epoch. This is the fencing guarantee that prevents a frozen
// leader's late PutEnd / client-expiry deletes from poisoning Redis.
TEST(MasterMetaRedisStoreLive, LeaderEpochFencesStaleWriter) {
    const char* connstring = std::getenv("MOONCAKE_META_REDIS_TEST_CONNSTRING");
    if (connstring == nullptr || *connstring == '\0') {
        GTEST_SKIP() << "MOONCAKE_META_REDIS_TEST_CONNSTRING is not set";
    }
    const std::string ns = "fence-smoke-" +
                           std::to_string(std::chrono::system_clock::now()
                                              .time_since_epoch()
                                              .count());
    auto make_store = [&]() {
        MasterMetaRedisStore::Config cfg;
        cfg.connstring = connstring;
        cfg.ns = ns;
        cfg.num_buckets = 32;
        cfg.write_conns = 2;
        return std::make_unique<MasterMetaRedisStore>(std::move(cfg));
    };
    auto stale = make_store();
    auto fresh = make_store();
    ASSERT_TRUE(stale->StartLeaderEpoch());
    ASSERT_TRUE(fresh->StartLeaderEpoch());
    ASSERT_LT(stale->Epoch(), fresh->Epoch());

    const std::string tenant = "default";
    const std::string key = "fenced-key";
    // The write APIs report a lost fence as a successful call carrying a
    // `false` result, so the value has to be checked, not has_value().
    auto stale_put = stale->PutObject(0, tenant, key, "stale");
    ASSERT_TRUE(stale_put.has_value());
    EXPECT_FALSE(*stale_put);
    EXPECT_TRUE(stale->FenceLost());
    auto fresh_put = fresh->PutObject(0, tenant, key, "fresh");
    ASSERT_TRUE(fresh_put.has_value());
    EXPECT_TRUE(*fresh_put);

    auto stale_del = stale->DelObject(0, tenant, key);
    ASSERT_TRUE(stale_del.has_value());
    EXPECT_FALSE(*stale_del);
    auto fresh_del = fresh->DelObject(0, tenant, key);
    ASSERT_TRUE(fresh_del.has_value());
    EXPECT_TRUE(*fresh_del);

    StandbySegmentInfo seg;
    seg.segment_name = "fence-segment";
    seg.transport_endpoint = "fence-segment:1";
    seg.capacity = 4096;
    seg.is_memory_segment = true;
    auto stale_put_seg = stale->PutSegment(seg);
    ASSERT_TRUE(stale_put_seg.has_value());
    EXPECT_FALSE(*stale_put_seg);
    auto fresh_put_seg = fresh->PutSegment(seg);
    ASSERT_TRUE(fresh_put_seg.has_value());
    EXPECT_TRUE(*fresh_put_seg);
    {
        auto recovered = fresh->RecoverSegments();
        ASSERT_TRUE(recovered.has_value());
        ASSERT_EQ(recovered->size(), 1u);
        EXPECT_EQ((*recovered)[0].transport_endpoint, seg.transport_endpoint);
    }
    auto stale_del_seg = stale->DelSegment(seg.transport_endpoint);
    ASSERT_TRUE(stale_del_seg.has_value());
    EXPECT_FALSE(*stale_del_seg);
    auto fresh_del_seg = fresh->DelSegment(seg.transport_endpoint);
    ASSERT_TRUE(fresh_del_seg.has_value());
    EXPECT_TRUE(*fresh_del_seg);
    auto empty = fresh->RecoverSegments();
    ASSERT_TRUE(empty.has_value());
    EXPECT_TRUE(empty->empty());
}

}  // namespace
}  // namespace mooncake
