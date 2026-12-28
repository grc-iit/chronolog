#ifndef CHRONOLOG_HDF5ARCHIVEREADINGAGENT_H
#define CHRONOLOG_HDF5ARCHIVEREADINGAGENT_H

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <list>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <ArchiveManifest.h>
#include <chrono_monitor.h>
#include <chronolog_errcode.h>
#include <EventPredicate.h>
#include <StoryChunk.h>

namespace fs = std::filesystem;

namespace chronolog
{

// A filtered tail stops between file groups once it scans this many records,
// so a sparse filter can advance through the archive a page at a time.
constexpr std::size_t kTailScanLimit = 262144;

// Reads a story's events back from the HDF5 archive.
//
// The files of a story are found through the archive manifest (see
// ArchiveManifest.h): every grapher appends a record for each file it
// publishes and for each story or chronicle whose files it deletes. A replay
// first reads what the logs gained since the last replay, so a file is found as
// soon as its record is appended, without listing any directory. Archives
// written before 3.3.0, which kept files flat in the archive directory with no
// manifest, are not read.
class HDF5ArchiveReadingAgent
{
public:
    explicit HDF5ArchiveReadingAgent(std::string const& archive_path, std::size_t tail_scan_limit = kTailScanLimit)
        : archive_path_(fs::absolute(expandTilde(fs::path(archive_path))).make_preferred().string())
        , tail_scan_limit_(tail_scan_limit)
    {}

    ~HDF5ArchiveReadingAgent() { shutdown(); }

    // Reads the manifest.
    int initialize();

    int shutdown() { return 0; }

    int readStoryChunkFile(const ChronicleName&,
                           const StoryName&,
                           uint64_t,
                           uint64_t,
                           std::list<StoryChunk*>&,
                           const std::string&,
                           EventPredicate const& predicate = {},
                           std::size_t* scannedEvents = nullptr);

    // Every event the archive holds in [start_time, end_time) that matches
    // the validated predicate.
    // CL_SUCCESS when every file that should hold some was read, including when
    // there are none; an error when a file could not be read or the archive
    // directory is missing, with whatever the readable files held in the list.
    // A file removed since it was recorded (its story was destroyed) is
    // skipped and not an error.
    int readArchivedStory(const ChronicleName&,
                          const StoryName&,
                          uint64_t,
                          uint64_t,
                          std::list<StoryChunk*>&,
                          EventPredicate const& predicate = {});

    using EventAcceptor = std::function<bool(LogEvent const&)>;

    struct BoundedReadResult
    {
        int status = CL_SUCCESS;
        uint64_t stop_point = 0;
    };

    // Bounded variant of readArchivedStory for [startTime, endTime).
    //
    // When startTime >= endTime, returns {CL_ERR_INVALID_ARG, startTime} at
    // once without touching the manifest index or reading any file.
    //
    // Finds the same recorded ranges as readArchivedStory (with its max_span
    // look-back before startTime and skipping ranges ending at or below
    // startTime), and reads them in ascending start-time order, reading all
    // files sharing a start time together, each whole up to endTime. A read
    // file whose own range extends past stop_point may therefore contribute
    // events in [stop_point, endTime) to listOfChunks; the caller clips at
    // stop_point.
    //
    // Stops after a start-time group when maxEvents matching events in the
    // range have passed accept. With a nonempty validated predicate, the
    // scan limit also stops the read and counts every record in the files
    // read. Both limits leave all groups starting at or before startTime
    // in the read, so success always gives stop_point > startTime.
    //
    // The caller owns every StoryChunk appended to listOfChunks, on success
    // and on error. On CL_SUCCESS, stop_point is the start time of the first
    // recorded range not read, or endTime when every range was read (including
    // when there are none). On a file read error, an incomplete manifest read,
    // or a missing archive directory, returns the error with
    // stop_point = startTime; listOfChunks holds whatever the readable files
    // gave before the failure, while stop_point = startTime claims none of it.
    // A still-recorded file that is missing is a read error. A manifest
    // deletion removes the file from the plan.
    BoundedReadResult readArchivedStoryBounded(const ChronicleName& chronicleName,
                                               const StoryName& storyName,
                                               uint64_t startTime,
                                               uint64_t endTime,
                                               std::list<StoryChunk*>& listOfChunks,
                                               std::size_t maxEvents,
                                               EventAcceptor const& accept = {},
                                               EventPredicate const& predicate = {});

private:
    // One file the manifest recorded: where it is, and the logs that recorded
    // it (ids into manifest_tails_). Graphers never publish the same name (see
    // ArchiveLayout.h), so normally one log; a log copied or written by hand
    // can repeat a path, and each log's deletion then takes only its own claim.
    struct RecordedFile
    {
        std::string path;
        std::vector<uint32_t> logs;
        uint64_t indexedAt;
    };

    // The files recorded for one start time, and the latest end among them:
    // the base file of a window, its later writes, a salvage file.
    struct RecordedRange
    {
        uint64_t end = 0;
        std::vector<RecordedFile> files;
    };

    // A story's recorded files by start time (ns), and the longest range among
    // them: a range reaching into a replay starts at most that long before it.
    struct RecordedStory
    {
        uint64_t max_span = 0;
        std::map<uint64_t, RecordedRange> ranges;
    };

    using StoryKey = std::pair<ChronicleName, StoryName>;

    struct PlannedRange
    {
        uint64_t start = 0;
        std::vector<std::string> files;
    };

    BoundedReadResult readArchivedRanges(const ChronicleName& chronicleName,
                                         const StoryName& storyName,
                                         uint64_t startTime,
                                         uint64_t endTime,
                                         std::list<StoryChunk*>& listOfChunks,
                                         std::optional<std::size_t> maxEvents,
                                         EventAcceptor const& accept,
                                         EventPredicate const& predicate);

    fs::path expandTilde(fs::path path)
    {
        if(!path.empty() && path.string()[0] == '~')
        {
            const char* home = getenv("HOME");
            if(home)
            {
                return fs::path(home) / path.string().substr(1);
            }
            LOG_ERROR("[HDF5ArchiveReadingAgent] HOME environment variable is not set. Cannot expand tilde in "
                      "path: {}",
                      path.string());
        }
        return path;
    }

    // Applies whatever the manifest logs gained since the last call, and
    // follows any log that appeared since. false when a log or the manifest
    // directory could not be read: the index may miss files. Caller holds
    // index_mutex_. log_count, when given, receives the number of logs.
    bool refreshFromManifest(std::size_t* log_count = nullptr);
    void applyRecord(ArchiveManifestRecord const& record, uint32_t log);
    // Drops what a deletion covers from the index. Every grapher records a
    // destroy in its own log, after that log's records of the files, so a
    // deletion takes its log off each file it covers, and a file no other log
    // recorded is dropped. Nothing is looked up (see the .cpp).
    void applyDeletion(ArchiveManifestRecord const& record, uint32_t log);

    std::string archive_path_;
    const std::size_t tail_scan_limit_;
    std::mutex index_mutex_;
    // log path -> id, and the tail of each log by id
    std::map<std::string, uint32_t> log_ids_;
    std::vector<ArchiveManifestTail> manifest_tails_;
    // Each bounded read only plans files indexed by its first refresh.
    uint64_t theIndexedFileCount = 0;
    // (chronicle, story) -> the files recorded for it
    std::map<StoryKey, RecordedStory> recorded_files_;
};

} // namespace chronolog

#endif //CHRONOLOG_HDF5ARCHIVEREADINGAGENT_H
