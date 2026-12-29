#include <gtest/gtest.h>
#include <cstring>
#include <chrono>
#include <filesystem>
#include <atomic>
#include <array>
#include <map>
#include <algorithm>
#include <mutex>
#include <string>
#include <vector>

extern "C" {
#include <raft.h>
}

#include <abt.h>
#include <abt-io.h>
#include <thallium.hpp>

#include "../include/mochi-raft.hpp"

namespace tl = thallium;
namespace fs = std::filesystem;

static void yield_ms(int ms) {
    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(ms);
    while (std::chrono::steady_clock::now() < deadline) {
        ABT_thread_yield();
    }
}

class NoOpFsm : public mraft::Fsm {
public:
    int apply(std::string_view data) override {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            applied_.emplace_back(data);
        }
        applied_count_.fetch_add(1);
        return 0;
    }
    // Snapshot format: each command followed by '\n'
    int snapshot(std::string& out) override {
        std::lock_guard<std::mutex> lock(mutex_);
        out.clear();
        for (auto& cmd : applied_) out += cmd + '\n';
        return 0;
    }
    int restore(std::string_view in) override {
        std::lock_guard<std::mutex> lock(mutex_);
        applied_.clear();
        for (size_t end; (end = in.find('\n')) != std::string_view::npos;
             in.remove_prefix(end + 1))
            applied_.emplace_back(in.substr(0, end));
        applied_count_.store(static_cast<int>(applied_.size()));
        return 0;
    }
    // Forget everything, as a restarted process would
    void clear() { restore({}); }
    int applied_count() const { return applied_count_.load(); }
    std::vector<std::string> applied() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return applied_;
    }

private:
    std::atomic<int> applied_count_{0};
    mutable std::mutex mutex_;
    std::vector<std::string> applied_;
};

static constexpr int N = 3;

class ClusterTest : public ::testing::Test {
protected:
    void SetUp() override {
        for (int i = 0; i < N; i++) {
            char tpl[] = "/tmp/mochi-raft-cluster-XXXXXX";
            char* dir = mkdtemp(tpl);
            ASSERT_NE(dir, nullptr);
            dirs_[i] = dir;
        }

        abt_io_ = abt_io_init(1);
        ASSERT_NE(abt_io_, ABT_IO_INSTANCE_NULL);

        for (int i = 0; i < N; i++) {
            engines_[i] = std::make_unique<tl::engine>(
                "na+sm", THALLIUM_SERVER_MODE, true, 1);
            addrs_[i] = static_cast<std::string>(engines_[i]->self());
        }
    }

    void TearDown() override {
        // Messages are one-way and a server cannot be destroyed while one of
        // its handlers is queued or running: stop all the servers, then let the
        // messages already sent be delivered before destroying any of them.
        for (int i = 0; i < N; i++) {
            if (servers_[i]) servers_[i]->shutdown();
        }
        yield_ms(500);
        for (int i = 0; i < N; i++) {
            servers_[i].reset();
        }
        // Let the messages already sent be handled before finalizing: margo
        // cannot free all its execution streams if a handler is still pending
        yield_ms(500);
        for (int i = 0; i < N; i++) {
            engines_[i]->finalize();
            engines_[i].reset();
        }
        if (abt_io_ != ABT_IO_INSTANCE_NULL) {
            abt_io_finalize(abt_io_);
        }
        for (int i = 0; i < N; i++) {
            fs::remove_all(dirs_[i]);
        }
    }

    void create_and_bootstrap() {
        std::vector<std::pair<raft_id, std::string>> cluster;
        for (int i = 0; i < N; i++) {
            cluster.push_back({static_cast<raft_id>(i + 1), addrs_[i]});
        }

        for (int i = 0; i < N; i++) {
            auto pool = engines_[i]->get_handler_pool();
            servers_[i] = std::make_unique<mraft::MochiRaftServer>(
                *engines_[i], abt_io_, static_cast<raft_id>(i + 1),
                pool, pool, dirs_[i], fsms_[i]);
        }

        // Bootstrap all nodes with the same cluster configuration
        for (int i = 0; i < N; i++) {
            ASSERT_EQ(servers_[i]->bootstrap(cluster), 0);
        }
    }

    int find_leader() {
        for (int i = 0; i < N; i++) {
            if (servers_[i] && servers_[i]->state() == RAFT_LEADER) {
                return i;
            }
        }
        return -1;
    }

    bool wait_for_leader(int timeout_ms = 10000) {
        auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            if (find_leader() >= 0) return true;
            yield_ms(10);
        }
        return false;
    }

    // wait_for_leader() returns as soon as one node considers itself leader,
    // possibly before the others have received anything from it
    bool wait_for_followers(int timeout_ms = 10000) {
        auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            int leader = find_leader();
            int followers = 0;
            for (int i = 0; leader >= 0 && i < N; i++) {
                if (i != leader && servers_[i]->state() == RAFT_FOLLOWER &&
                    !servers_[i]->leader().second.empty())
                    followers++;
            }
            if (followers == N - 1) return true;
            yield_ms(10);
        }
        return false;
    }

    std::string dirs_[N];
    abt_io_instance_id abt_io_ = ABT_IO_INSTANCE_NULL;
    std::unique_ptr<tl::engine> engines_[N];
    std::string addrs_[N];
    std::unique_ptr<mraft::MochiRaftServer> servers_[N];
    NoOpFsm fsms_[N];
};

// Start servers 0 and 1 only, and submit enough commands for the leader to take
// a snapshot and discard the beginning of its log: server 2 then needs the
// snapshot to catch up.
class LaggingFollowerTest : public ClusterTest {
protected:
    void start_without_follower() {
        create_and_bootstrap();
        for (int i = 0; i < N; i++) {
            servers_[i]->set_snapshot_threshold(10);
            servers_[i]->set_snapshot_trailing(2);
        }
        ASSERT_EQ(servers_[0]->start(), 0);
        ASSERT_EQ(servers_[1]->start(), 0);
        ASSERT_TRUE(wait_for_leader());
        submit(25);
        ASSERT_GT(servers_[find_leader()]->log_start_index(), 2u);
    }

    void submit(int n) {
        std::atomic<int> done{0};
        for (int i = 0; i < n; i++) {
            std::string payload = "cmd-" + std::to_string(submitted_++);
            ASSERT_EQ(servers_[find_leader()]->submit(
                mraft::MochiRaftBuffer{payload.data(), payload.size()},
                false, [&done](int rv) { if (rv == 0) done++; }), 0);
        }
        ASSERT_TRUE(wait_until([&]() { return done.load() == n; }));
    }

    template <typename F> bool wait_until(F&& f) {
        auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::seconds(10);
        while (!f() && std::chrono::steady_clock::now() < deadline)
            yield_ms(10);
        return f();
    }

    void restart_follower() {
        servers_[2]->shutdown();
        servers_[2].reset();
        fsms_[2].clear();
        auto pool = engines_[2]->get_handler_pool();
        servers_[2] = std::make_unique<mraft::MochiRaftServer>(
            *engines_[2], abt_io_, 3, pool, pool, dirs_[2], fsms_[2]);
        servers_[2]->set_snapshot_threshold(10);
        servers_[2]->set_snapshot_trailing(2);
        ASSERT_EQ(servers_[2]->start(), 0);
    }

    // The follower applied every command, and each entry it holds in its log
    // is at the same index as on the leader
    void check_follower() {
        ASSERT_TRUE(wait_until([&]() {
            return fsms_[2].applied_count() >= submitted_;
        })) << "follower applied " << fsms_[2].applied_count()
            << " of " << submitted_;
        int leader = find_leader();
        ASSERT_GE(leader, 0);
        EXPECT_EQ(fsms_[2].applied(), fsms_[leader].applied());

        raft_index last = servers_[leader]->commit_index();
        ASSERT_TRUE(wait_until([&]() {
            return servers_[2]->commit_index() >= last;
        }));
        yield_ms(100); // let them take their own snapshots
        raft_index first = std::max(servers_[leader]->log_start_index(),
                                    servers_[2]->log_start_index());
        auto read_log = [&](int i) {
            std::map<raft_index, std::string> log;
            if (first > last) return log;
            auto it = servers_[i]->entries(first, last);
            while (it.advance()) log[it.current().index] = it.current().data;
            return log;
        };
        EXPECT_EQ(read_log(2), read_log(leader));
    }

    int submitted_ = 0;
};

TEST_F(LaggingFollowerTest, InstallSnapshot) {
    start_without_follower();
    ASSERT_EQ(servers_[2]->start(), 0);
    check_follower();

    // Entries received after the snapshot are appended and applied
    submit(5);
    check_follower();

    // and keep their index across a restart
    restart_follower();
    check_follower();
    submit(5);
    check_follower();
}

TEST_F(LaggingFollowerTest, RestartRightAfterInstallSnapshot) {
    start_without_follower();
    ASSERT_EQ(servers_[2]->start(), 0);
    check_follower();

    restart_follower();
    submit(5);
    check_follower();
    restart_follower();
    submit(1);
    check_follower();
}

TEST_F(LaggingFollowerTest, SnapshotThatCannotBeStored) {
    start_without_follower();
    // A directory where the snapshot gets written makes storing it fail
    ASSERT_TRUE(fs::create_directory(dirs_[2] + "/snapshot.tmp"));
    ASSERT_EQ(servers_[2]->start(), 0);

    EXPECT_TRUE(wait_until([&]() {
        return servers_[2]->state() == RAFT_UNAVAILABLE;
    }));
    EXPECT_EQ(fsms_[2].applied_count(), 0);
}

TEST_F(ClusterTest, ThreeNodeElection) {
    create_and_bootstrap();

    // Start all servers
    for (int i = 0; i < N; i++) {
        ASSERT_EQ(servers_[i]->start(), 0);
    }

    // Wait for a leader to emerge
    ASSERT_TRUE(wait_for_leader())
        << "No leader elected within timeout";

    ASSERT_TRUE(wait_for_followers());
    int leader = find_leader();
    EXPECT_GE(leader, 0);
    EXPECT_LE(leader, N - 1);

    // Verify followers
    int follower_count = 0;
    for (int i = 0; i < N; i++) {
        if (i != leader) {
            EXPECT_EQ(servers_[i]->state(), RAFT_FOLLOWER)
                << "Server " << i << " is not a follower";
            follower_count++;
        }
    }
    EXPECT_EQ(follower_count, N - 1);

    for (int i = 0; i < N; i++) {
        servers_[i]->shutdown();
    }
}

TEST_F(ClusterTest, SubmitAndReplicate) {
    create_and_bootstrap();

    for (int i = 0; i < N; i++) {
        ASSERT_EQ(servers_[i]->start(), 0);
    }

    ASSERT_TRUE(wait_for_leader());
    int leader = find_leader();
    ASSERT_GE(leader, 0);

    // Submit an entry on the leader
    const char* data = "replicated-data";
    ASSERT_EQ(servers_[leader]->submit(mraft::MochiRaftBuffer{data, strlen(data)}), 0);

    // Wait for commit index to advance on the leader
    raft_index initial = servers_[leader]->commit_index();
    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::seconds(10);
    while (servers_[leader]->commit_index() <= initial &&
           std::chrono::steady_clock::now() < deadline) {
        yield_ms(10);
    }

    EXPECT_GT(servers_[leader]->commit_index(), initial)
        << "Leader's commit index did not advance";

    // Wait a bit for FSM application to propagate
    yield_ms(500);

    // Verify FSM::apply() was called on the leader
    EXPECT_GE(fsms_[leader].applied_count(), 1)
        << "Leader FSM did not apply any entries";

    for (int i = 0; i < N; i++) {
        servers_[i]->shutdown();
    }
}

TEST_F(ClusterTest, SubmitAndReplicateOverRdma) {
    create_and_bootstrap();

    // threshold=0: every non-empty entry goes via RDMA bulk transfer
    for (int i = 0; i < N; i++) {
        servers_[i]->set_rdma_config(0, 5000.0, 0.0);
    }

    for (int i = 0; i < N; i++) {
        ASSERT_EQ(servers_[i]->start(), 0);
    }

    ASSERT_TRUE(wait_for_leader());
    int leader = find_leader();
    ASSERT_GE(leader, 0);

    const char* data = "rdma-replicated-data";
    ASSERT_EQ(servers_[leader]->submit(mraft::MochiRaftBuffer{data, strlen(data)}), 0);

    raft_index initial = servers_[leader]->commit_index();
    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::seconds(10);
    while (servers_[leader]->commit_index() <= initial &&
           std::chrono::steady_clock::now() < deadline) {
        yield_ms(10);
    }

    EXPECT_GT(servers_[leader]->commit_index(), initial)
        << "Leader's commit index did not advance over RDMA";

    yield_ms(500);

    EXPECT_GE(fsms_[leader].applied_count(), 1)
        << "Leader FSM did not apply any entries after RDMA replication";

    for (int i = 0; i < N; i++) {
        servers_[i]->shutdown();
    }
}

TEST_F(ClusterTest, SubmitWithCallback) {
    create_and_bootstrap();

    for (int i = 0; i < N; i++) {
        ASSERT_EQ(servers_[i]->start(), 0);
    }

    ASSERT_TRUE(wait_for_leader());
    int leader = find_leader();
    ASSERT_GE(leader, 0);

    std::atomic<int> callback_rv{-1};
    const char* data = "cluster-callback-test";
    ASSERT_EQ(servers_[leader]->submit(
        mraft::MochiRaftBuffer{data, strlen(data)},
        true,
        [&](int rv) { callback_rv.store(rv); }), 0);

    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (callback_rv.load() == -1 &&
           std::chrono::steady_clock::now() < deadline)
        yield_ms(10);

    EXPECT_EQ(callback_rv.load(), 0);

    for (int i = 0; i < N; i++) {
        servers_[i]->shutdown();
    }
}

TEST_F(ClusterTest, IsolateLeaderNewElection) {
    create_and_bootstrap();

    for (int i = 0; i < N; i++) {
        ASSERT_EQ(servers_[i]->start(), 0);
    }

    ASSERT_TRUE(wait_for_leader());
    int old_leader = find_leader();
    ASSERT_GE(old_leader, 0);

    // Isolate the leader (both directions)
    servers_[old_leader]->set_isolation(mraft::IsolationMode::BOTH);

    // Wait for a new leader to emerge among the remaining nodes
    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::seconds(15);
    int new_leader = -1;
    while (std::chrono::steady_clock::now() < deadline) {
        for (int i = 0; i < N; i++) {
            if (i != old_leader && servers_[i]->state() == RAFT_LEADER) {
                new_leader = i;
                break;
            }
        }
        if (new_leader >= 0) break;
        yield_ms(10);
    }

    ASSERT_GE(new_leader, 0)
        << "No new leader elected after isolating old leader";
    EXPECT_NE(new_leader, old_leader);

    // Deisolate the old leader — it should rejoin as follower
    servers_[old_leader]->set_isolation(mraft::IsolationMode::NONE);

    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < deadline) {
        if (servers_[old_leader]->state() == RAFT_FOLLOWER) break;
        yield_ms(10);
    }

    EXPECT_EQ(servers_[old_leader]->state(), RAFT_FOLLOWER)
        << "Old leader did not rejoin as follower after deisolation";

    for (int i = 0; i < N; i++) {
        servers_[i]->shutdown();
    }
}

TEST_F(ClusterTest, OldLeaderReplacesConflictingEntries) {
    create_and_bootstrap();

    for (int i = 0; i < N; i++) {
        ASSERT_EQ(servers_[i]->start(), 0);
    }

    ASSERT_TRUE(wait_for_leader());
    int old_leader = find_leader();
    ASSERT_GE(old_leader, 0);

    auto submit = [&](int server, const char* data) {
        return servers_[server]->submit(
            mraft::MochiRaftBuffer{data, strlen(data)}, false);
    };

    // These entries only reach the log of the isolated leader
    servers_[old_leader]->set_isolation(mraft::IsolationMode::BOTH);
    ASSERT_EQ(submit(old_leader, "stale-1"), 0);
    ASSERT_EQ(submit(old_leader, "stale-2"), 0);

    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::seconds(15);
    int new_leader = -1;
    while (new_leader < 0 && std::chrono::steady_clock::now() < deadline) {
        for (int i = 0; i < N; i++) {
            if (i != old_leader && servers_[i]->state() == RAFT_LEADER)
                new_leader = i;
        }
        yield_ms(10);
    }
    ASSERT_GE(new_leader, 0);

    ASSERT_EQ(submit(new_leader, "fresh-1"), 0);
    ASSERT_EQ(submit(new_leader, "fresh-2"), 0);

    servers_[old_leader]->set_isolation(mraft::IsolationMode::NONE);

    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (fsms_[old_leader].applied_count() < 2 &&
           std::chrono::steady_clock::now() < deadline) {
        yield_ms(10);
    }

    EXPECT_EQ(fsms_[old_leader].applied(),
              (std::vector<std::string>{"fresh-1", "fresh-2"}));

    for (int i = 0; i < N; i++) {
        servers_[i]->shutdown();
    }
}

TEST_F(ClusterTest, ForwardSubmit) {
    create_and_bootstrap();

    for (int i = 0; i < N; i++) {
        ASSERT_EQ(servers_[i]->start(), 0);
    }

    ASSERT_TRUE(wait_for_leader());
    ASSERT_TRUE(wait_for_followers());
    int leader = find_leader();
    ASSERT_GE(leader, 0);

    int follower = -1;
    for (int i = 0; i < N; i++) {
        if (i != leader) { follower = i; break; }
    }
    ASSERT_GE(follower, 0);

    // forward=false on a follower must fail immediately
    {
        const char* d = "no-forward";
        EXPECT_NE(servers_[follower]->submit(
            mraft::MochiRaftBuffer{d, strlen(d)}, false), 0);
    }

    // forward=true on a follower must forward to the leader and invoke callback
    std::atomic<int> callback_rv{-1};
    const char* data = "forwarded-entry";
    ASSERT_EQ(servers_[follower]->submit(
        mraft::MochiRaftBuffer{data, strlen(data)}, true,
        [&](int rv) { callback_rv.store(rv); }), 0);

    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (callback_rv.load() == -1 &&
           std::chrono::steady_clock::now() < deadline)
        yield_ms(10);

    EXPECT_EQ(callback_rv.load(), 0);

    for (int i = 0; i < N; i++) {
        servers_[i]->shutdown();
    }
}

TEST_F(ClusterTest, LeadershipTransfer) {
    create_and_bootstrap();

    for (int i = 0; i < N; i++) {
        ASSERT_EQ(servers_[i]->start(), 0);
    }

    ASSERT_TRUE(wait_for_leader());
    ASSERT_TRUE(wait_for_followers());
    int leader = find_leader();
    ASSERT_GE(leader, 0);

    // Pick a follower to transfer to
    int target = -1;
    for (int i = 0; i < N; i++) {
        if (i != leader) { target = i; break; }
    }
    ASSERT_GE(target, 0);

    raft_id target_id = static_cast<raft_id>(target + 1);
    ASSERT_EQ(servers_[leader]->transfer(target_id), 0);

    // Wait for the target to become leader
    auto deadline = std::chrono::steady_clock::now() +
                    std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < deadline) {
        if (servers_[target]->state() == RAFT_LEADER) break;
        yield_ms(10);
    }

    EXPECT_EQ(servers_[target]->state(), RAFT_LEADER)
        << "Target node did not become leader after transfer";

    for (int i = 0; i < N; i++) {
        servers_[i]->shutdown();
    }
}

TEST_F(ClusterTest, DestroyServerWithQueuedMessages) {
    create_and_bootstrap();

    // Recreate one server with an RPC pool that nothing executes for now, so
    // that the handlers of the messages sent by its peers stay queued.
    auto rpc_pool = tl::pool::create(tl::pool::access::mpmc);
    const int victim = N - 1;
    servers_[victim].reset();
    servers_[victim] = std::make_unique<mraft::MochiRaftServer>(
        *engines_[victim], abt_io_, static_cast<raft_id>(victim + 1),
        engines_[victim]->get_handler_pool(), *rpc_pool, dirs_[victim],
        fsms_[victim]);
    // It would otherwise disrupt the others with elections, since it does not
    // process their messages
    servers_[victim]->set_isolation(mraft::IsolationMode::OUTBOUND);

    for (int i = 0; i < N; i++) {
        ASSERT_EQ(servers_[i]->start(), 0);
    }
    ASSERT_TRUE(wait_for_leader());

    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (rpc_pool->total_size() == 0 &&
           std::chrono::steady_clock::now() < deadline)
        yield_ms(10);
    ASSERT_GT(rpc_pool->total_size(), 0u);

    // Destroy the server while its peers keep sending to it
    servers_[victim].reset();

    // Now run the handlers that were queued before the destruction
    auto xstream = tl::xstream::create(tl::scheduler::predef::deflt, *rpc_pool);
    yield_ms(200);
    xstream->join();

    // The remaining servers are still functional
    ASSERT_TRUE(wait_for_leader());
    int leader = find_leader();
    std::atomic<int> callback_rv{-1};
    const char* data = "after-destroy";
    ASSERT_EQ(servers_[leader]->submit(
        mraft::MochiRaftBuffer{data, strlen(data)}, true,
        [&](int rv) { callback_rv.store(rv); }), 0);
    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (callback_rv.load() == -1 &&
           std::chrono::steady_clock::now() < deadline)
        yield_ms(10);
    EXPECT_EQ(callback_rv.load(), 0);

    for (int i = 0; i < N; i++) {
        if (servers_[i]) servers_[i]->shutdown();
    }
}

int main(int argc, char** argv) {
    ABT_init(0, NULL);
    ::testing::InitGoogleTest(&argc, argv);
    int result = RUN_ALL_TESTS();
    ABT_finalize();
    return result;
}
