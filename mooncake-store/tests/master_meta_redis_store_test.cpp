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

TEST(MasterMetaRedisStoreCodec, EncodeFieldIsLengthPrefixed) {
    const std::string binary_key = std::string("k\x00:\x01/end", 8);
    EXPECT_EQ(MasterMetaRedisStore::EncodeField("default", "simple/key"),
              std::string("0007defaultsimple/key"));
    EXPECT_EQ(MasterMetaRedisStore::EncodeField("", "empty-tenant-key"),
              std::string("0000empty-tenant-key"));
    EXPECT_EQ(MasterMetaRedisStore::EncodeField("tenant-1", ""),
              std::string("0008tenant-1"));
    EXPECT_EQ(MasterMetaRedisStore::EncodeField("t", binary_key),
              std::string("0001t") + binary_key);
}

TEST(MasterMetaRedisStoreKeys, ObjHashKeyUsesFixedWidth) {
    auto store = MakeStore("mc1", 1024);
    EXPECT_EQ(store.ObjHashPrefix(), "mc1:obj:");
    EXPECT_EQ(store.ObjHashKey(7), "mc1:obj:0007");
    EXPECT_EQ(store.ObjHashKey(1023), "mc1:obj:1023");
}

TEST(MasterMetaRedisStoreKeys, EmptyNamespaceOmitsPrefix) {
    auto store = MakeStore("", 1024);
    EXPECT_EQ(store.ObjHashPrefix(), "obj:");
    EXPECT_EQ(store.ObjHashKey(3), "obj:0003");
    EXPECT_EQ(store.SegHashKey(), "seg");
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

}  // namespace
}  // namespace mooncake
