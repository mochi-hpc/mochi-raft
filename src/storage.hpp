#pragma once

extern "C" {
#include <raft.h>
}
#include <abt-io.h>
#include <atomic>
#include <string>
#include <cstdint>
#include <vector>

namespace mraft {

class Storage {
public:
    Storage(abt_io_instance_id abt_io, const std::string& dir);
    ~Storage();

    // Initialize storage (verify/create directory)
    int init();

    // Set once something could not be persisted: the server must then stop
    // taking part in the cluster. Cleared by load().
    void set_failed() { failed_.store(true); }
    bool failed() const { return failed_.load(); }

    // Synchronous metadata persistence (must complete before sending messages)
    int set_term(raft_term term);
    int set_vote(raft_id voted_for);

    // Load metadata from disk (term + voted_for)
    int load_metadata(raft_term* term, raft_id* voted_for);

    // Load all persistent state at startup for the RAFT_START event.
    // Caller must free returned entries with raft_free().
    int load(raft_term* term, raft_id* voted_for,
             raft_index* start_index,
             struct raft_entry** entries, size_t* n_entries);

    // Append entries to the log (synchronous for now).
    // Any entry already at or after first_index is removed first.
    // The storage takes ownership of entry buffer data.
    int append(raft_index first_index,
               const struct raft_entry* entries, unsigned n);

    // Truncate log from the given index onwards (inclusive).
    int truncate(raft_index from_index);

    // Discard the whole log, which a snapshot replaces: the next entry appended
    // is at next_index.
    int reset(raft_index next_index);

    // Get entries from the in-memory cache for AppendEntries messages.
    // Returns pointers into the cache; caller must NOT free them.
    // Returns 0 on success, or an error if entries are not in cache.
    int get_entries(raft_index first_index, unsigned n,
                    const struct raft_entry** entries);

    // First log index still present in the in-memory cache.
    // Entries before this index have been discarded (covered by a snapshot).
    raft_index first_cached_index() const { return cache_start_index_; }

    // Bootstrap: write initial configuration as the first log entry.
    int bootstrap(const struct raft_configuration* conf);

    // Write a snapshot atomically (snapshot.tmp → snapshot rename).
    // conf must remain valid for the duration of the call.
    int snapshot_put(raft_index index, raft_term term,
                     raft_index conf_index,
                     const struct raft_configuration& conf,
                     const char* data, size_t len);

    // Load the latest snapshot.  Returns RAFT_NOTFOUND if none exists.
    // On success, caller must call raft_configuration_close(&meta.configuration).
    int snapshot_get(struct raft_snapshot_metadata& meta, std::string& data);

    // Remove in-memory cache entries and closed segment files whose
    // last_index is strictly less than from_index. The current segment is
    // closed, and the newest closed segment is always kept.
    int discard_before(raft_index from_index);

private:
    // Metadata
    static constexpr size_t METADATA_SIZE = 32;
    static constexpr uint64_t METADATA_FORMAT = 1;

    struct Metadata {
        uint64_t version = 0;
        raft_term term = 0;
        raft_id voted_for = 0;
    };

    int write_metadata_file(unsigned short index, const Metadata& meta);
    int read_metadata_file(unsigned short index, Metadata* meta);

    // Segment file entry format:
    //   [term:8][type:1][padding:7][data_len:8][data:data_len][padding to 8-byte align]
    static constexpr size_t ENTRY_HEADER_SIZE = 24; // 8 + 1 + 7 + 8
    static constexpr size_t SEGMENT_MAX_SIZE = 8 * 1024 * 1024; // 8MB

    struct SegmentInfo {
        std::string path;
        raft_index first_index;
        raft_index last_index;
        uint64_t open_counter; // N in open-N, NOT_OPEN for closed segments
    };

    static constexpr uint64_t NOT_OPEN = UINT64_MAX;

    int scan_segments(std::vector<SegmentInfo>& segments);
    int load_segment(const SegmentInfo& seg,
                     std::vector<struct raft_entry>& entries);
    int ensure_open_segment();
    int close_current_segment();
    std::string segment_path(raft_index first, raft_index last);
    std::string open_segment_path(uint64_t counter);
    std::string current_segment_path();

    static size_t align8(size_t n) { return (n + 7) & ~size_t(7); }

    abt_io_instance_id abt_io_;
    std::string dir_;
    Metadata metadata_;
    std::atomic<bool> failed_{false};

    // In-memory entry cache for filling AppendEntries messages
    std::vector<struct raft_entry> entry_cache_;
    raft_index cache_start_index_ = 1; // Index of first entry in cache

    // Current append state
    raft_index next_index_ = 1;   // Next log index to assign
    int open_fd_ = -1;            // Current open segment fd
    uint64_t open_counter_ = 0;   // Counter for open segment naming
    raft_index open_first_ = 0;   // First index in current open segment
    raft_index open_last_ = 0;    // Last index in current open segment
    size_t open_size_ = 0;        // Bytes written to current segment
    // No closed segment precedes the next entries (the log was discarded), so
    // nothing on disk would tell the index of an open segment on restart
    bool unanchored_ = false;
};

} // namespace mochi_raft
