#include <algorithm>
#include <memory>
#include <memory_resource>
#include <string>
#include <string_view>
#include <vector>
#include <H5Cpp.h>

#include <ArchiveLayout.h>
#include <chronolog_errcode.h>
#include <EventFields.h>
#include <StoryChunkWriter.h>
#include <HDF5FileAccess.h>
#include <HDF5ArchiveReadingAgent.h>

// Helper function to format uint64_t with comma separators
std::string formatWithCommas(uint64_t value)
{
    std::string str = std::to_string(value);
    int pos = str.length() - 3;
    while(pos > 0)
    {
        str.insert(pos, ",");
        pos -= 3;
    }
    return str;
}

namespace chronolog
{
namespace
{
// how much of a manifest log one read takes at most
constexpr std::size_t kManifestPieceBytes = 4 * 1024 * 1024;

// The records of one read and the memory HDF5 puts their variable-length bytes
// in. A read that fails partway leaves records that point to buffers HDF5 has
// already given back, and records that still hold bytes of the file instead of
// a pointer. So nothing may free what a record points to: giving a buffer back
// does nothing, and all of them go with this object.
class ArchiveRecords
{
public:
    explicit ArchiveRecords(std::size_t count)
        : records(count)
    {}

    // LogEventHVL frees its buffers, but these belong to the arena.
    ~ArchiveRecords()
    {
        for(auto& record: records)
        {
            record.logRecord = {};
            record.eventFields = {};
        }
    }

    ArchiveRecords(ArchiveRecords const&) = delete;
    ArchiveRecords& operator=(ArchiveRecords const&) = delete;

    void read(H5::DataSet const& dataset, H5::CompType const& memory_type)
    {
        H5::DSetMemXferPropList transfer;
        transfer.setVlenMemManager(allocate, &arena, release, nullptr);
        dataset.read(records.data(), memory_type, H5::DataSpace::ALL, H5::DataSpace::ALL, transfer);
    }

    std::vector<LogEventHVL> records;

private:
    // Called by HDF5, which is C code: no exception may leave it. When it
    // returns null, HDF5 fails the read.
    static void* allocate(std::size_t size, void* arena) noexcept
    {
        try
        {
            // the bytes need no alignment
            return static_cast<std::pmr::monotonic_buffer_resource*>(arena)->allocate(size, 1);
        }
        catch(...)
        {
            return nullptr;
        }
    }

    static void release(void*, void*) noexcept {}

    std::pmr::monotonic_buffer_resource arena;
};
} // namespace

struct ErrorReport
{
    std::vector<std::string> messages;
};

herr_t error_walker(unsigned int n, const H5E_error2_t* err_desc, void* client_data)
{
    // Cast the client_data back to our ErrorReport struct
    auto* report = static_cast<ErrorReport*>(client_data);

    // Get the major and minor error strings
    char maj[256], min[256];
    H5Eget_msg(err_desc->maj_num, nullptr, maj, 256);
    H5Eget_msg(err_desc->min_num, nullptr, min, 256);

    // Format the detailed error message
    std::string msg = "HDF5 Error #" + std::to_string(n) + ":\n" + "  File: " + err_desc->file_name + "\n" +
                      "  Line: " + std::to_string(err_desc->line) + "\n" + "  Function: " + err_desc->func_name + "\n" +
                      "  Major Error: " + maj + "\n" + "  Minor Error: " + min + "\n" +
                      "  Description: " + err_desc->desc;

    // Add the formatted message to our report
    report->messages.push_back(msg);

    // Return 0 to continue walking the stack
    return 0;
}

int chronolog::HDF5ArchiveReadingAgent::readStoryChunkFile(const ChronicleName& chronicleName,
                                                           const StoryName& storyName,
                                                           uint64_t startTime,
                                                           uint64_t endTime,
                                                           std::list<StoryChunk*>& listOfChunks,
                                                           const std::string& file_name,
                                                           EventPredicate const& predicate,
                                                           std::size_t* scannedEvents)
{
    std::unique_ptr<H5::H5File> file;
    bool has_events_outside_range = false;
    try
    {
        H5::Exception::dontPrint();

        LOG_DEBUG("[HDF5ArchiveReadingAgent] Opening file {}", file_name);
        // locking off: the grapher writes these files from another node while
        // this read is in flight (see HDF5FileAccess.h)
        file = std::make_unique<H5::H5File>(file_name,
                                            H5F_ACC_SWMR_READ,
                                            H5::FileCreatPropList::DEFAULT,
                                            archiveFileAccess());

        std::string dataset_name = "/story_chunks/data.vlen_bytes";
        LOG_DEBUG("[HDF5ArchiveReadingAgent] Opening dataset {}", dataset_name);
        H5::DataSet dataset = file->openDataSet(dataset_name);

        H5::DataSpace dataspace = dataset.getSpace();
        hsize_t dims_out[2] = {0, 0};
        dataspace.getSimpleExtentDims(dims_out, nullptr);
        LOG_DEBUG("[HDF5ArchiveReadingAgent] Reading dataset {} with {} events",
                  dataset_name,
                  formatWithCommas(dims_out[0]));

        H5::CompType const file_type = dataset.getCompType();
        bool const with_fields = file_type.getNmembers() == 6;
        H5::CompType const expected_type = with_fields ? StoryChunkWriter::createEventWithFieldsCompoundType()
                                                       : StoryChunkWriter::createEventCompoundType();
        if(file_type != expected_type &&
           (with_fields || file_type != StoryChunkWriter::createLegacyEventCompoundType()))
        {
            LOG_WARNING("[HDF5ArchiveReadingAgent] Compound type mismatch in {}", file_name);
            return CL_ERR_UNKNOWN;
        }

        LOG_DEBUG("[HDF5ArchiveReadingAgent] Reading data from dataset {}", dataset_name);
        // The memory type also lets HDF5 widen legacy client ids to 64 bits.
        H5::CompType const memory_type = StoryChunkWriter::createEventMemoryType(with_fields);
        ArchiveRecords archive_records(dims_out[0]);
        std::vector<LogEventHVL> const& data = archive_records.records;
        if(!data.empty())
        {
            archive_records.read(dataset, memory_type);
        }
        if(scannedEvents)
            *scannedEvents += data.size();

        uint64_t const story_id = data.empty() ? 0 : data.front().storyId;
        bool const filter_events = !predicate.empty();
        std::unique_ptr<StoryChunk> story_chunk;
        for(auto const& event_hvl: data)
        {
            std::string_view fields;
            if(with_fields && event_hvl.eventFields.len != 0)
            {
                fields = {static_cast<char const*>(event_hvl.eventFields.p), event_hvl.eventFields.len};
                if(checkFieldsBlock(fields) != CL_SUCCESS)
                {
                    LOG_WARNING("[HDF5ArchiveReadingAgent] Invalid event fields in {} at time {}",
                                file_name,
                                event_hvl.eventTime);
                    return CL_ERR_UNKNOWN;
                }
            }
            if(has_events_outside_range)
            {
                continue;
            }
            if(event_hvl.eventTime < startTime)
            {
                LOG_DEBUG("[HDF5ArchiveReadingAgent] Skipping event with time {} outside range {}-{}",
                          formatWithCommas(event_hvl.eventTime),
                          formatWithCommas(startTime),
                          formatWithCommas(endTime));
                continue;
            }
            if(event_hvl.eventTime >= endTime)
            {
                LOG_DEBUG("[HDF5ArchiveReadingAgent] Stopping reading events with time {} outside range {}-{}",
                          formatWithCommas(event_hvl.eventTime),
                          formatWithCommas(startTime),
                          formatWithCommas(endTime));
                has_events_outside_range = true;
                if(!with_fields)
                {
                    break;
                }
                // A damaged block makes the whole file unreadable, even
                // when the event falls outside the requested range.
                continue;
            }

            if(filter_events &&
               !predicate.matches(EventSequence{event_hvl.eventTime, event_hvl.clientId, event_hvl.eventIndex}, fields))
            {
                continue;
            }
            if(!story_chunk)
                story_chunk = std::make_unique<StoryChunk>(chronicleName, storyName, story_id, startTime, endTime);
            LogEvent event(event_hvl.storyId,
                           event_hvl.eventTime,
                           event_hvl.clientId,
                           event_hvl.eventIndex,
                           std::string(static_cast<char const*>(event_hvl.logRecord.p), event_hvl.logRecord.len),
                           std::string(fields));
            if(story_chunk->insertEvent(event) == 0)
            {
                LOG_WARNING("[HDF5ArchiveReadingAgent] Failed to insert event with time {} into StoryChunk {}-{}",
                            formatWithCommas(event_hvl.eventTime),
                            chronicleName,
                            storyName);
            }
            else
            {
                LOG_DEBUG("[HDF5ArchiveReadingAgent] Inserted a new event with time {} into StoryChunk {}-{}, "
                          "the chunk has {} events now",
                          formatWithCommas(event_hvl.eventTime),
                          chronicleName,
                          storyName,
                          story_chunk->getEventCount());
            }
        }

        if(story_chunk && story_chunk->getEventCount() > 0)
        {
            auto const event_count = story_chunk->getEventCount();
            listOfChunks.emplace_back(story_chunk.get());
            story_chunk.release();
            LOG_DEBUG("[HDF5ArchiveReadingAgent] Inserted a StoryChunk with {} events {}-{} range {}-{} into list",
                      formatWithCommas(event_count),
                      chronicleName,
                      storyName,
                      formatWithCommas(startTime),
                      formatWithCommas(endTime));
        }
        else
        {
            LOG_DEBUG("[HDF5ArchiveReadingAgent] No events in {}-{} matched for range {}-{}, "
                      "no StoryChunk added to list",
                      chronicleName,
                      storyName,
                      formatWithCommas(startTime),
                      formatWithCommas(endTime));
        }
    }
    catch(H5::FileIException& error)
    {
        LOG_ERROR("[HDF5ArchiveReadingAgent] reading file {} : FileIException: {} in C Function: {}",
                  file_name,
                  error.getCDetailMsg(),
                  error.getCFuncName());
        ErrorReport report;
        H5::Exception::walkErrorStack(H5E_WALK_UPWARD, error_walker, &report);
        for(const auto& msg: report.messages) { LOG_ERROR("[HDF5ArchiveReadingAgent] {}", msg); }

        return -1;
    }
    catch(H5::Exception& error)
    {
        LOG_ERROR("[HDF5ArchiveReadingAgent] reading file {} : Exception: {} in C Function: {}",
                  file_name,
                  error.getCDetailMsg(),
                  error.getCFuncName());
        ErrorReport report;
        H5::Exception::walkErrorStack(H5E_WALK_UPWARD, error_walker, &report);
        for(const auto& msg: report.messages) { LOG_ERROR("[HDF5ArchiveReadingAgent] {}", msg); }
        return -1;
    }
    if(has_events_outside_range)
    {
        LOG_DEBUG("[HDF5ArchiveReadingAgent] Some events are outside the range {}-{}, returning 1 to indicate no more "
                  "files to read",
                  formatWithCommas(startTime),
                  formatWithCommas(endTime));
        return 1;
    }
    else
    {
        LOG_DEBUG("[HDF5ArchiveReadingAgent] All events are within the range {}-{}, returning 0",
                  formatWithCommas(startTime),
                  formatWithCommas(endTime));
        return 0;
    }
}

void chronolog::HDF5ArchiveReadingAgent::applyDeletion(ArchiveManifestRecord const& record, uint32_t log)
{
    // Takes the deletion's log off every file of one story, and drops the
    // story's entry once nothing is left in it. Returns the next story.
    // A deletion that carries a bound covers only the files of its writer's
    // destroyed story: files of the writer process that started at
    // writer_start with an incarnation up to the bound, and any of an earlier
    // process. A file that process wrote later belongs to the story created
    // again (see HDF5FileChunkExtractor's DestroyScope).
    auto const covers = [&record](RecordedFile const& file)
    {
        if(record.incarnation_bound == UINT64_MAX)
        {
            return true;
        }
        WindowFileName parsed;
        if(!parseWindowFileName(fs::path(file.path).filename().string(), parsed))
        {
            return true;
        }
        return parsed.writer_start != record.writer_start || parsed.incarnation <= record.incarnation_bound;
    };
    auto const release_story = [this, log, &covers](auto story_it)
    {
        auto& ranges = story_it->second.ranges;
        for(auto range_it = ranges.begin(); range_it != ranges.end();)
        {
            auto& files = range_it->second.files;
            // Every grapher runs a destroy and records it in its own log,
            // after that log's records of the files, so each log's deletion
            // lets go of its own files, and nothing needs looking up. The log
            // comes off first: a remove_if predicate may not change elements.
            for(RecordedFile& file: files)
            {
                if(covers(file))
                {
                    file.logs.erase(std::remove(file.logs.begin(), file.logs.end(), log), file.logs.end());
                }
            }
            files.erase(std::remove_if(files.begin(),
                                       files.end(),
                                       [](RecordedFile const& file) { return file.logs.empty(); }),
                        files.end());
            range_it = files.empty() ? ranges.erase(range_it) : std::next(range_it);
        }
        return ranges.empty() ? recorded_files_.erase(story_it) : std::next(story_it);
    };
    if(record.whole_chronicle)
    {
        // a chronicle's stories sort together, from its empty story name on
        for(auto story_it = recorded_files_.lower_bound(StoryKey(record.chronicle, StoryName()));
            story_it != recorded_files_.end() && story_it->first.first == record.chronicle;)
        {
            story_it = release_story(story_it);
        }
    }
    else
    {
        auto const story_it = recorded_files_.find(StoryKey(record.chronicle, record.story));
        if(story_it != recorded_files_.end())
        {
            release_story(story_it);
        }
    }
}

void chronolog::HDF5ArchiveReadingAgent::applyRecord(ArchiveManifestRecord const& record, uint32_t log)
{
    if(record.op == ArchiveManifestRecord::Op::DELETE)
    {
        applyDeletion(record, log);
        return;
    }
    std::string const path = (fs::path(archive_path_) / record.file).string();
    RecordedStory& story = recorded_files_[StoryKey(record.chronicle, record.story)];
    RecordedRange& range = story.ranges[record.start];
    range.end = std::max(range.end, record.end);
    if(record.end > record.start)
    {
        story.max_span = std::max(story.max_span, record.end - record.start);
    }
    for(RecordedFile& file: range.files)
    {
        if(file.path == path)
        {
            // the same path again, from a re-read log or a second log naming
            // it: remember every log that recorded it, so a deletion in one of
            // them leaves the others' record standing
            if(std::find(file.logs.begin(), file.logs.end(), log) == file.logs.end())
            {
                file.logs.push_back(log);
            }
            return;
        }
    }
    range.files.push_back(RecordedFile{path, {log}, ++theIndexedFileCount});
}

bool chronolog::HDF5ArchiveReadingAgent::refreshFromManifest(std::size_t* log_count)
{
    bool listing_failed = false;
    std::vector<std::string> const logs = listArchiveManifestLogs(archive_path_, &listing_failed);
    bool complete = !listing_failed;
    for(std::string const& log: logs)
    {
        auto const [id_it, added] = log_ids_.emplace(log, static_cast<uint32_t>(manifest_tails_.size()));
        if(added)
        {
            manifest_tails_.emplace_back(log);
        }
        uint32_t const id = id_it->second;
        ArchiveManifestTail& tail = manifest_tails_[id];
        // in pieces, so a long log is never held whole
        uint64_t offset_before = 0;
        do {
            offset_before = tail.offset();
            std::vector<ArchiveManifestRecord> records;
            if(tail.readNew(records, kManifestPieceBytes) != CL_SUCCESS)
            {
                LOG_WARNING("[HDF5ArchiveReadingAgent] Could not read the archive manifest log {}", log);
                complete = false;
                break;
            }
            for(ArchiveManifestRecord const& record: records) { applyRecord(record, id); }
        } while(tail.offset() != offset_before);
    }
    if(log_count != nullptr)
    {
        *log_count = logs.size();
    }
    return complete;
}

int chronolog::HDF5ArchiveReadingAgent::initialize()
{
    std::lock_guard<std::mutex> lock(index_mutex_);
    std::error_code ec;
    if(!fs::is_directory(archive_path_, ec))
    {
        LOG_ERROR("[HDF5ArchiveReadingAgent] The archive directory {} does not exist", archive_path_);
        return CL_ERR_UNKNOWN;
    }
    std::size_t log_count = 0;
    refreshFromManifest(&log_count);
    if(log_count == 0)
    {
        // the graphers write their logs into their hdf5_archive_dir: a player
        // whose story_files_dir differs finds none, ever
        LOG_WARNING("[HDF5ArchiveReadingAgent] No archive manifest in {} yet. If no grapher has started, that is "
                    "expected; otherwise check that chrono_player's story_files_dir names the same directory as "
                    "chrono_grapher's hdf5_archive_dir",
                    archive_path_);
    }
    return CL_SUCCESS;
}

chronolog::HDF5ArchiveReadingAgent::BoundedReadResult
chronolog::HDF5ArchiveReadingAgent::readArchivedRanges(const ChronicleName& chronicleName,
                                                       const StoryName& storyName,
                                                       uint64_t startTime,
                                                       uint64_t endTime,
                                                       std::list<StoryChunk*>& listOfChunks,
                                                       std::optional<std::size_t> maxEvents,
                                                       EventAcceptor const& accept,
                                                       EventPredicate const& predicate)
{
    const StoryKey story_key(chronicleName, storyName);
    constexpr std::size_t bounded_batch_size = 16;
    std::vector<PlannedRange> ranges_to_read;
    uint64_t indexed_through = 0;
    // Caller holds index_mutex_. Copy a batch of whole start-time groups
    // and return the first eligible start that was left out.
    auto const plan_ranges = [&](std::optional<uint64_t> from)
    {
        ranges_to_read.clear();
        auto const story_it = recorded_files_.find(story_key);
        if(story_it == recorded_files_.end())
        {
            return endTime;
        }
        RecordedStory const& story = story_it->second;
        uint64_t const first_start = (startTime > story.max_span) ? startTime - story.max_span : 0;
        for(auto it = story.ranges.lower_bound(from.value_or(first_start)); it != story.ranges.end(); ++it)
        {
            auto const& [start, range] = *it;
            if(start >= endTime)
            {
                break;
            }
            // Files within a range are added in index order. Ignore files
            // another reader indexed after our initial manifest refresh.
            if(range.end <= startTime || range.files.empty() || range.files.front().indexedAt > indexed_through)
            {
                continue;
            }
            if(maxEvents && ranges_to_read.size() == bounded_batch_size)
            {
                return start;
            }
            PlannedRange planned;
            planned.start = start;
            for(RecordedFile const& file: range.files)
            {
                if(file.indexedAt > indexed_through)
                {
                    break;
                }
                planned.files.push_back(file.path);
            }
            ranges_to_read.push_back(std::move(planned));
        }
        return endTime;
    };

    bool index_complete;
    uint64_t next_start;
    {
        std::lock_guard<std::mutex> lock(index_mutex_);
        std::error_code ec;
        if(!fs::is_directory(archive_path_, ec))
        {
            LOG_ERROR("[HDF5ArchiveReadingAgent] The archive directory {} does not exist", archive_path_);
            return BoundedReadResult{CL_ERR_UNKNOWN, startTime};
        }
        index_complete = refreshFromManifest();
        if(maxEvents && !index_complete)
        {
            return BoundedReadResult{CL_ERR_UNKNOWN, startTime};
        }
        indexed_through = theIndexedFileCount;
        next_start = plan_ranges(std::nullopt);
    }

    int read_status = index_complete ? CL_SUCCESS : CL_ERR_UNKNOWN;
    std::size_t accepted_events = 0;
    std::size_t scanned_events = 0;
    bool const limit_scan = maxEvents && !predicate.empty();
    auto const page_full_before = [&](uint64_t start)
    {
        return maxEvents && start > startTime &&
               (accepted_events >= *maxEvents || (limit_scan && scanned_events >= tail_scan_limit_));
    };
    for(;;)
    {
        for(PlannedRange const& range: ranges_to_read)
        {
            if(page_full_before(range.start))
            {
                return BoundedReadResult{CL_SUCCESS, range.start};
            }
            for(std::string const& file: range.files)
            {
                if(!maxEvents)
                {
                    std::error_code ec;
                    if(!fs::exists(file, ec) && !ec)
                    {
                        // Replay preserves its behavior while a deletion's
                        // manifest record is still pending.
                        LOG_DEBUG("[HDF5ArchiveReadingAgent] {} no longer exists; skipping it", file);
                        continue;
                    }
                }
                std::size_t const chunks_before = listOfChunks.size();
                if(readStoryChunkFile(chronicleName,
                                      storyName,
                                      startTime,
                                      endTime,
                                      listOfChunks,
                                      file,
                                      predicate,
                                      limit_scan ? &scanned_events : nullptr) < 0)
                {
                    read_status = CL_ERR_UNKNOWN;
                    if(maxEvents)
                    {
                        return BoundedReadResult{read_status, startTime};
                    }
                    continue;
                }
                if(maxEvents && listOfChunks.size() > chunks_before)
                {
                    StoryChunk const* const chunk = listOfChunks.back();
                    if(!accept)
                    {
                        accepted_events += static_cast<std::size_t>(chunk->getEventCount());
                    }
                    else
                    {
                        for(auto it = chunk->begin(); it != chunk->end(); ++it)
                        {
                            if(accept(it->second))
                            {
                                ++accepted_events;
                            }
                        }
                    }
                }
            }
        }
        if(next_start == endTime || page_full_before(next_start))
        {
            return BoundedReadResult{read_status, read_status == CL_SUCCESS ? next_start : startTime};
        }
        std::lock_guard<std::mutex> lock(index_mutex_);
        next_start = plan_ranges(next_start);
    }
}

int chronolog::HDF5ArchiveReadingAgent::readArchivedStory(const ChronicleName& chronicleName,
                                                          const StoryName& storyName,
                                                          uint64_t startTime,
                                                          uint64_t endTime,
                                                          std::list<StoryChunk*>& listOfChunks,
                                                          EventPredicate const& predicate)
{
    return readArchivedRanges(chronicleName, storyName, startTime, endTime, listOfChunks, std::nullopt, {}, predicate)
            .status;
}

chronolog::HDF5ArchiveReadingAgent::BoundedReadResult
chronolog::HDF5ArchiveReadingAgent::readArchivedStoryBounded(const ChronicleName& chronicleName,
                                                             const StoryName& storyName,
                                                             uint64_t startTime,
                                                             uint64_t endTime,
                                                             std::list<StoryChunk*>& listOfChunks,
                                                             std::size_t maxEvents,
                                                             EventAcceptor const& accept,
                                                             EventPredicate const& predicate)
{
    if(startTime >= endTime)
    {
        return BoundedReadResult{CL_ERR_INVALID_ARG, startTime};
    }
    return readArchivedRanges(chronicleName, storyName, startTime, endTime, listOfChunks, maxEvents, accept, predicate);
}

} // namespace chronolog
