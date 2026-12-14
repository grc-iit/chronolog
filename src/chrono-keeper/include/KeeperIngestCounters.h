#ifndef CHRONOLOG_KEEPER_INGEST_COUNTERS_H
#define CHRONOLOG_KEEPER_INGEST_COUNTERS_H

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include <AdmissionWindow.h>
#include <chronolog_types.h>

namespace chronolog
{

struct IngestCounts
{
    uint64_t admitted = 0;
    uint64_t too_late = 0;
    uint64_t too_early = 0;
    uint64_t late_merges = 0;
    uint64_t discards = 0; // Includes late merges.

    bool operator==(IngestCounts const& other) const
    {
        return admitted == other.admitted && too_late == other.too_late && too_early == other.too_early &&
               late_merges == other.late_merges && discards == other.discards;
    }
};

// An entry lives through keeper shutdown. A refusal can arrive before a
// pipeline exists, and a retired pipeline's counts still belong in the summary.
class KeeperIngestCounters
{
    struct AtomicCounts
    {
        std::atomic<uint64_t> admitted{0};
        std::atomic<uint64_t> tooLate{0};
        std::atomic<uint64_t> tooEarly{0};
        std::atomic<uint64_t> lateMerges{0};
        std::atomic<uint64_t> otherDiscards{0};

        IngestCounts read() const
        {
            auto const late = lateMerges.load(std::memory_order_relaxed);
            return {admitted.load(std::memory_order_relaxed),
                    tooLate.load(std::memory_order_relaxed),
                    tooEarly.load(std::memory_order_relaxed),
                    late,
                    late + otherDiscards.load(std::memory_order_relaxed)};
        }
    };

    struct StoryCounters
    {
        explicit StoryCounters(StoryId id)
            : story(id)
        {}

        StoryId const story;
        StoryCounters* next = nullptr;
        std::size_t depth = 0;
        AtomicCounts counts;
    };

    // A full bucket can overflow before all 4096 story slots are used.
    static constexpr std::size_t maxBucketStories = 16;

public:
    static constexpr std::size_t maxSummaryStories = 8;
    struct Snapshot
    {
        using StoryCounts = std::pair<StoryId, IngestCounts>;

        IngestCounts totals;
        IngestCounts other_stories;
        std::vector<StoryCounts> stories; // Affected stories, sorted by ID.

        std::vector<StoryCounts> summaryStories(Snapshot const* previous = nullptr) const
        {
            struct RankedStory
            {
                StoryCounts const* story;
                uint64_t new_problems;
                bool changed;
            };
            std::vector<RankedStory> ranked;
            ranked.reserve(stories.size());
            for(auto const& story: stories)
            {
                auto const& [id, counts] = story;
                auto const before = previous ? previous->storyCounts(id) : IngestCounts{};
                auto const new_problems = (counts.too_late - before.too_late) + (counts.too_early - before.too_early) +
                                          (counts.discards - before.discards);
                ranked.push_back({&story, new_problems, !(counts == before)});
            }
            auto const count = std::min(ranked.size(), maxSummaryStories);
            std::partial_sort(ranked.begin(),
                              ranked.begin() + count,
                              ranked.end(),
                              [](RankedStory const& lhs, RankedStory const& rhs)
                              {
                                  if(lhs.new_problems != rhs.new_problems)
                                      return lhs.new_problems > rhs.new_problems;
                                  if(lhs.changed != rhs.changed)
                                      return lhs.changed;
                                  return lhs.story->first < rhs.story->first;
                              });

            std::vector<StoryCounts> result;
            result.reserve(count);
            for(std::size_t i = 0; i < count; ++i) result.push_back(*ranked[i].story);
            return result;
        }

    private:
        IngestCounts storyCounts(StoryId id) const
        {
            auto const entry = std::lower_bound(stories.begin(),
                                                stories.end(),
                                                id,
                                                [](StoryCounts const& entry, StoryId id) { return entry.first < id; });
            return entry != stories.end() && entry->first == id ? entry->second : IngestCounts{};
        }
    };

    KeeperIngestCounters()
    {
        for(auto& bucket: buckets) std::atomic_init(&bucket, static_cast<StoryCounters*>(nullptr));
    }

    ~KeeperIngestCounters()
    {
        for(auto const& bucket: buckets)
        {
            auto* entry = bucket.load(std::memory_order_relaxed);
            while(entry)
            {
                auto* next = entry->next;
                delete entry;
                entry = next;
            }
        }
    }

    void recordAdmission(StoryId story, Admission decision, Admission classification)
    {
        auto& entry = getOrAdd(story);
        if(decision == Admission::Admitted)
            entry.admitted.fetch_add(1, std::memory_order_relaxed);
        if(classification == Admission::TooLate)
            entry.tooLate.fetch_add(1, std::memory_order_relaxed);
        else if(classification == Admission::TooEarly)
            entry.tooEarly.fetch_add(1, std::memory_order_relaxed);
    }

    void recordDiscard(StoryId story, uint64_t count = 1)
    {
        getOrAdd(story).otherDiscards.fetch_add(count, std::memory_order_relaxed);
    }

    void recordLateMergeDiscard(StoryId story) { getOrAdd(story).lateMerges.fetch_add(1, std::memory_order_relaxed); }

    IngestCounts counts(StoryId story) const
    {
        auto const* entry = find(buckets[story % buckets.size()].load(std::memory_order_acquire), story);
        return entry ? entry->counts.read() : IngestCounts{};
    }

    Snapshot snapshot() const
    {
        Snapshot result;
        result.other_stories = overflow.read();
        result.totals = result.other_stories;
        for(auto const& bucket: buckets)
        {
            for(auto const* entry = bucket.load(std::memory_order_acquire); entry; entry = entry->next)
            {
                auto const counts = entry->counts.read();
                result.totals.admitted += counts.admitted;
                result.totals.too_late += counts.too_late;
                result.totals.too_early += counts.too_early;
                result.totals.late_merges += counts.late_merges;
                result.totals.discards += counts.discards;
                if(counts.too_late || counts.too_early || counts.discards)
                    result.stories.emplace_back(entry->story, counts);
            }
        }
        std::sort(result.stories.begin(),
                  result.stories.end(),
                  [](auto const& lhs, auto const& rhs) { return lhs.first < rhs.first; });
        return result;
    }

private:
    static StoryCounters* find(StoryCounters* entry, StoryId story, StoryCounters* end = nullptr)
    {
        for(; entry != end; entry = entry->next)
            if(entry->story == story)
                return entry;
        return nullptr;
    }

    AtomicCounts& getOrAdd(StoryId story)
    {
        auto& bucket = buckets[story % buckets.size()];
        auto* head = bucket.load(std::memory_order_acquire);
        StoryCounters* checked = nullptr;
        std::unique_ptr<StoryCounters> candidate;
        for(;;)
        {
            if(auto* entry = find(head, story, checked))
                return entry->counts;
            auto const depth = head ? head->depth : 0;
            if(depth == maxBucketStories)
                return overflow;
            if(!candidate)
                candidate = std::make_unique<StoryCounters>(story);

            // Published links are immutable. A failed exchange adds a prefix
            // to the chain, so the next lookup visits only the new entries.
            checked = head;
            candidate->next = head;
            candidate->depth = depth + 1;
            if(bucket.compare_exchange_strong(head,
                                              candidate.get(),
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire))
                return candidate.release()->counts;
        }
    }

    std::array<std::atomic<StoryCounters*>, 256> buckets{};
    AtomicCounts overflow;
};

} // namespace chronolog

#endif
