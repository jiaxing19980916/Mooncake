#include "eviction/mirror_batcher.h"

#include "ha/kv/master_meta_redis_store.h"

#include <algorithm>
#include <utility>

#include <glog/logging.h>

#include "master_metric_manager.h"

namespace mooncake {
namespace eviction {

MirrorBatcher::MirrorBatcher(MasterMetaRedisStore* store, Config config)
    : store_(store),
      config_(config),
      route_count_(1) {
    config_.batch_size = std::clamp<size_t>(config_.batch_size, 1, 4096);
    config_.queue_limit = std::clamp<size_t>(config_.queue_limit, 1, 1000000);
    config_.flush_threads = std::clamp(config_.flush_threads, 1, 64);
    config_.queue_wait_ms = std::clamp(config_.queue_wait_ms, 0, 60000);
    config_.linger_us = std::clamp(config_.linger_us, 0, 100000);
    config_.routes = std::clamp<size_t>(config_.routes, 1, 64);
    const size_t store_routes =
        store_ != nullptr ? std::max<size_t>(1, store_->RouteCount()) : 1;
    route_count_ = std::min(config_.routes, store_routes);
    routes_.reserve(route_count_);
    for (size_t i = 0; i < route_count_; ++i) routes_.emplace_back();
    for (int i = 0; i < config_.flush_threads; ++i) {
        flushers_.emplace_back([this] { FlushLoop(); });
    }
}

MirrorBatcher::~MirrorBatcher() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    work_cv_.notify_all();
    space_cv_.notify_all();
    for (auto& flusher : flushers_) {
        if (flusher.joinable()) flusher.join();
    }
    FailRemaining();
}

tl::expected<void, ErrorCode> MirrorBatcher::Submit(
    size_t route, BatchMutation mutation,
    Completion done) {
    if (route >= routes_.size())
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    std::unique_lock<std::mutex> lock(mutex_);
    if (stopping_) return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    if (pending_ >= config_.queue_limit) {
        const auto deadline =
            std::chrono::steady_clock::now() +
            std::chrono::milliseconds(config_.queue_wait_ms);
        space_cv_.wait_until(lock, deadline, [this] {
            return stopping_ || pending_ < config_.queue_limit;
        });
        if (stopping_ ||
            pending_ >= config_.queue_limit) {
            MasterMetricManager::instance().inc_evict_mirror_backpressure();
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }
    Entry entry;
    entry.mutation = std::move(mutation);
    entry.done = std::move(done);
    auto& queue = routes_[route];
    queue.entries.push_back(std::move(entry));
    ++pending_;
    if (!queue.ready) {
        queue.ready = true;
        ready_.push_back(route);
    }
    lock.unlock();
    work_cv_.notify_one();
    return {};
}

void MirrorBatcher::FlushLoop() {
    while (true) {
        size_t route = 0;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            work_cv_.wait(lock, [this] {
                return !ready_.empty() || (stopping_ && pending_ == 0);
            });
            if (ready_.empty()) return;
            route = ready_.front();
            ready_.pop_front();
            routes_[route].ready = false;
        }
        if (config_.linger_us > 0) {
            std::this_thread::sleep_for(
                std::chrono::microseconds(config_.linger_us));
        }
        std::deque<Entry> batch;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto& queue = routes_[route].entries;
            const size_t take = std::min(config_.batch_size, queue.size());
            for (size_t i = 0; i < take; ++i) {
                batch.push_back(std::move(queue.front()));
                queue.pop_front();
            }
        }
        if (batch.empty()) continue;
        std::vector<BatchMutation> mutations;
        mutations.reserve(batch.size());
        for (const auto& entry : batch) {
            mutations.push_back(entry.mutation);
        }
        std::vector<BatchOpResult> outcomes(
            batch.size(), BatchOpResult::kFailed);
        bool overall = false;
        try {
            auto results = store_->ApplyBatch(route, mutations);
            if (results.has_value()) {
                outcomes = std::move(*results);
                overall = true;
            }
        } catch (const std::exception& e) {
            LOG(ERROR) << "eviction mirror batch threw: " << e.what();
        } catch (...) {
            LOG(ERROR) << "eviction mirror batch threw an unknown exception";
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            pending_ -= batch.size();
            if (!routes_[route].entries.empty() &&
                !routes_[route].ready) {
                routes_[route].ready = true;
                ready_.push_back(route);
            }
        }
        space_cv_.notify_all();
        if (stopping_) {
            // The last in-flight batch may complete after the shutdown
            // notify_all; wake every waiter again so their predicate sees
            // pending_ == 0 and they can exit.
            work_cv_.notify_all();
        } else {
            work_cv_.notify_one();
        }
        for (size_t i = 0; i < batch.size(); ++i) {
            if (!batch[i].done) continue;
            try {
                batch[i].done(outcomes[i]);
            } catch (const std::exception& e) {
                LOG(ERROR) << "eviction mirror completion threw: " << e.what();
            } catch (...) {
                LOG(ERROR)
                    << "eviction mirror completion threw an unknown exception";
            }
        }
        if (overall) {
            MasterMetricManager::instance().inc_evict_mirror_batch(
                static_cast<int64_t>(batch.size()));
        }
    }
}

void MirrorBatcher::FailRemaining() {
    std::deque<Entry> leftovers;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto& queue : routes_) {
            for (auto& entry : queue.entries) {
                leftovers.push_back(std::move(entry));
            }
            queue.entries.clear();
            queue.ready = false;
        }
        ready_.clear();
        pending_ = 0;
    }
    // Completing outside the lock: a completion re-enters the service and may
    // take a key lock or wait on Redis.
    for (auto& entry : leftovers) {
        if (!entry.done) continue;
        try {
            entry.done(BatchOpResult::kFailed);
        } catch (const std::exception& e) {
            LOG(ERROR) << "eviction mirror completion threw: " << e.what();
        } catch (...) {
            LOG(ERROR)
                << "eviction mirror completion threw an unknown exception";
        }
    }
}

}  // namespace eviction
}  // namespace mooncake
