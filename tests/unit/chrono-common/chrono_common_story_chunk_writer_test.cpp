// StoryChunkWriter owns how a window reaches the archive, and both of the
// things it does with a file matter on a shared file system:
//
//   - it writes through a temporary name and renames into place, so a reader on
//     another node never opens a half-written file, and a write that fails
//     leaves nothing behind. A partial file under the window's own name would
//     be picked up by the player's directory listing and fail every replay of
//     that window, even after a re-sent chunk was written successfully to a
//     numbered sibling;
//   - it opens files with HDF5's advisory locking turned off. The grapher
//     writes while players on other nodes read, and on NFS without a lock
//     daemon, or a PFS without full byte-range locking, that lock turns into
//     spurious open failures rather than protection. One process writes a given
//     window file and readers only ever read, so the lock buys nothing here.

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <optional>
#include <string>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include <H5Cpp.h>

#include <ArchiveLayout.h>
#include <chrono_monitor.h>
#include <FileSync.h>
#include <HDF5FileAccess.h>
#include <StoryChunk.h>
#include <StoryChunkWriter.h>

namespace chl = chronolog;
namespace fs = std::filesystem;

namespace
{
constexpr uint64_t NS = 1000000000ULL;
constexpr chl::StoryId kStory = 7;

void ensureLogger()
{
    static bool done = false;
    if(!done)
    {
        chl::chrono_monitor::initialize("console", "", chl::LogLevel::err, "story_chunk_writer_test_logger");
        done = true;
    }
}

class ChunkWriter: public ::testing::Test
{
protected:
    void SetUp() override
    {
        ensureLogger();
        dir = fs::temp_directory_path() / ("chronolog_chunk_writer_test_" + std::to_string(::getpid()) + "_" +
                                           ::testing::UnitTest::GetInstance()->current_test_info()->name());
        fs::remove_all(dir);
        fs::create_directories(dir);
    }

    void TearDown() override { fs::remove_all(dir); }

    static chl::StoryChunk window(uint64_t start_secs,
                                  int events,
                                  std::size_t payload,
                                  std::string const& chronicle = "C",
                                  std::string const& story = "S")
    {
        chl::StoryChunk chunk(chronicle, story, kStory, start_secs * NS, (start_secs + 30) * NS);
        for(int i = 0; i < events; ++i)
        {
            chunk.insertEvent(chl::LogEvent(kStory, start_secs * NS + 1 + i, 1, i, std::string(payload, 'x')));
        }
        return chunk;
    }

    // every file under the archive directory, by its path relative to it
    std::vector<std::string> fileNames() const
    {
        std::vector<std::string> names;
        for(auto const& entry: fs::recursive_directory_iterator(dir))
        {
            if(entry.is_regular_file())
            {
                names.push_back(entry.path().lexically_relative(dir).string());
            }
        }
        std::sort(names.begin(), names.end());
        return names;
    }

    // the files as "<dir>/<start second>": a name's other fields only make it
    // unique (see ArchiveLayout.h)
    std::vector<std::string> windows() const
    {
        std::vector<std::string> out;
        for(std::string const& name: fileNames())
        {
            fs::path const path(name);
            std::string const file = path.filename().string();
            out.push_back((path.parent_path() / file.substr(0, file.find('.'))).string());
        }
        return out;
    }

    // every write's events are on disk: one file per write, each holding the
    // event count of a different chunk (the writes carried 1, 2, ... events)
    void expectOneFilePerWrite(int writes) const
    {
        std::vector<std::string> const names = fileNames();
        ASSERT_EQ(names.size(), static_cast<std::size_t>(writes)) << "files: " << ::testing::PrintToString(names);
        std::vector<hsize_t> event_counts;
        for(std::string const& name: names)
        {
            H5::H5File file((dir / name).string(),
                            H5F_ACC_RDONLY,
                            H5::FileCreatPropList::DEFAULT,
                            chl::archiveFileAccess());
            H5::DataSet const dataset = file.openDataSet("/story_chunks/data.vlen_bytes");
            event_counts.push_back(dataset.getSpace().getSimpleExtentNpoints());
        }
        std::sort(event_counts.begin(), event_counts.end());
        for(int i = 0; i < writes; ++i) { EXPECT_EQ(event_counts[i], static_cast<hsize_t>(1 + i)); }
    }

    fs::path dir;
};
} // namespace

TEST_F(ChunkWriter, ASuccessfulWriteLeavesOnlyTheWindowFile)
{
    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
    chl::StoryChunk chunk = window(60, 4, 16);

    EXPECT_GT(writer.writeStoryChunk(chunk), 0u);

    EXPECT_EQ(windows(), (std::vector<std::string>{"C/S/60"}));
    ASSERT_EQ(fileNames().size(), 1u);
    EXPECT_TRUE(chl::isWindowFileName(fs::path(fileNames()[0]).filename().string()));
}

TEST_F(ChunkWriter, PlainChunkKeepsItsType)
{
    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
    chl::StoryChunk chunk = window(60, 3, 16);
    std::string file_name;
    ASSERT_GT(writer.writeStoryChunk(chunk, &file_name), 0u);

    H5::CompType expected(std::size_t{48});
    expected.insertMember("storyId", 0, H5::PredType::NATIVE_UINT64);
    expected.insertMember("eventTime", 8, H5::PredType::NATIVE_UINT64);
    expected.insertMember("clientId", 16, H5::PredType::NATIVE_UINT64);
    expected.insertMember("eventIndex", 24, H5::PredType::NATIVE_UINT32);
    expected.insertMember("logRecord", 32, H5::VarLenType(H5::PredType::NATIVE_UINT8));

    H5::H5File file(file_name, H5F_ACC_RDONLY, H5::FileCreatPropList::DEFAULT, chl::archiveFileAccess());
    H5::DataSet const dataset = file.openDataSet("/story_chunks/data.vlen_bytes");
    EXPECT_TRUE(dataset.getCompType() == expected);
}

// A write that fails midway must not leave the window's name pointing at a file
// the player cannot read.
TEST_F(ChunkWriter, AFailedWriteLeavesNothingBehind)
{
    // in a child: cap how much this process may write to any file, so the
    // dataset write fails partway with EFBIG rather than raising SIGXFSZ
    pid_t const child = ::fork();
    ASSERT_NE(child, -1);
    if(child == 0)
    {
        ::signal(SIGXFSZ, SIG_IGN);
        rlimit const capped{4096, 4096};
        ::setrlimit(RLIMIT_FSIZE, &capped);
        chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
        chl::StoryChunk chunk = window(60, 400, 512);
        hsize_t const written = writer.writeStoryChunk(chunk);
        ::_exit(written == 0 ? 0 : 1);
    }
    int status = 0;
    ::waitpid(child, &status, 0);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0) << "the capped write was expected to fail";

    // no window file for a replay to trip over, and no leftover temporary
    EXPECT_TRUE(fileNames().empty()) << "left behind: " << fileNames().front();
}

// Two writes of one window can be in flight at once: the grapher runs more than
// one extraction stream, and a late or re-sent chunk writes its window again.
// Each write that reports success has settled its receipts, so it must leave a
// file of its own; one renamed over another loses the first one's events.
TEST_F(ChunkWriter, ConcurrentWritesOfOneWindowEachKeepTheirOwnFile)
{
    constexpr int kWriters = 12;
    std::vector<chl::StoryChunk> chunks;
    for(int i = 0; i < kWriters; ++i) { chunks.push_back(window(60, 1 + i, 16)); }

    std::atomic<int> waiting{kWriters};
    std::atomic<int> succeeded{0};
    std::vector<std::thread> writers;
    for(int i = 0; i < kWriters; ++i)
    {
        writers.emplace_back(
                [&, i]()
                {
                    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
                    // start together, so the writes overlap
                    --waiting;
                    while(waiting.load() > 0) { std::this_thread::yield(); }
                    if(writer.writeStoryChunk(chunks[i]) > 0)
                    {
                        ++succeeded;
                    }
                });
    }
    for(auto& writer: writers) { writer.join(); }
    ASSERT_EQ(succeeded.load(), kWriters);

    expectOneFilePerWrite(kWriters);
}

// The same across processes. The visor gives a story acquired anew a random
// recording group, so a story released and acquired again within one window
// has two graphers, on different nodes, writing that window to the shared
// archive. A lock inside one process does not reach the other.
TEST_F(ChunkWriter, ConcurrentWritesOfOneWindowFromSeparateProcessesEachKeepTheirOwnFile)
{
    constexpr int kWriters = 12;
    int go[2];
    ASSERT_EQ(::pipe(go), 0);
    std::vector<pid_t> children;
    for(int i = 0; i < kWriters; ++i)
    {
        pid_t const child = ::fork();
        ASSERT_NE(child, -1);
        if(child == 0)
        {
            ::close(go[1]);
            char byte = 0;
            // returns once the parent closes its end, so the writes start together
            (void)!::read(go[0], &byte, 1);
            chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
            chl::StoryChunk chunk = window(60, 1 + i, 16);
            ::_exit(writer.writeStoryChunk(chunk) > 0 ? 0 : 1);
        }
        children.push_back(child);
    }
    ::close(go[0]);
    ::close(go[1]);
    for(pid_t const child: children)
    {
        int status = 0;
        ::waitpid(child, &status, 0);
        ASSERT_TRUE(WIFEXITED(status));
        EXPECT_EQ(WEXITSTATUS(status), 0) << "a write failed";
    }

    expectOneFilePerWrite(kWriters);
}

TEST_F(ChunkWriter, ArchiveFilesAreOpenedWithoutFileLocking)
{
    hbool_t use_file_locking = true;
    hbool_t ignore_when_disabled = false;
    H5::FileAccPropList const fapl = chl::archiveFileAccess();

    ASSERT_GE(H5Pget_file_locking(fapl.getId(), &use_file_locking, &ignore_when_disabled), 0);
    EXPECT_FALSE(use_file_locking);
    // a VFD that cannot honour the setting must not turn it into an open failure
    EXPECT_TRUE(ignore_when_disabled);
}

// The reader opens the same files the writer produced; this is the round trip
// both halves of the locking change have to keep working.
TEST_F(ChunkWriter, AWrittenWindowCanBeOpenedForReadingWhileAnotherHandleIsOpen)
{
    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
    chl::StoryChunk chunk = window(60, 4, 16);
    std::string path;
    ASSERT_GT(writer.writeStoryChunk(chunk, &path), 0u);

    H5::H5File first(path, H5F_ACC_RDONLY, H5::FileCreatPropList::DEFAULT, chl::archiveFileAccess());
    EXPECT_NO_THROW({
        H5::H5File second(path, H5F_ACC_RDONLY, H5::FileCreatPropList::DEFAULT, chl::archiveFileAccess());
        second.close();
    });
    first.close();
}

// ---- where a window goes -----------------------------------------------------
//
// A window's file is <archive>/<chronicle>/<story>/<start second>.<writer
// tag>.<sequence>.vlen.h5. The directories keep the chronicle and story apart,
// so names may hold anything: only what a directory name cannot be is encoded.

TEST(ArchiveLayout, NamesAreKeptAsTypedExceptWhatADirectoryNameCannotHold)
{
    EXPECT_EQ(chl::encodeArchiveName("node01.cluster.local"), "node01.cluster.local");
    EXPECT_EQ(chl::encodeArchiveName("cpu usage-1_ü"), "cpu usage-1_ü");
    EXPECT_EQ(chl::encodeArchiveName("a/b"), "a%2Fb");
    EXPECT_EQ(chl::encodeArchiveName("100%"), "100%25");
    EXPECT_EQ(chl::encodeArchiveName("%2F"), "%252F");
    EXPECT_EQ(chl::encodeArchiveName("."), "%2E");
    EXPECT_EQ(chl::encodeArchiveName(".."), "%2E%2E");
    EXPECT_EQ(chl::encodeArchiveName("..."), "...");
    EXPECT_EQ(chl::encodeArchiveName(".hidden"), ".hidden");
    EXPECT_EQ(chl::encodeArchiveName(""), "%");
    // a NUL would cut the path short, into the directory of story "a"
    EXPECT_EQ(chl::encodeArchiveName(std::string("a\0b", 3)), "a%00b");
}

TEST(ArchiveLayout, NoEncodedNameIsTheManifestDirectory)
{
    EXPECT_NE(chl::encodeArchiveName("%manifest"), "%manifest");
}

TEST(ArchiveLayout, AStorysDirectorySitsInItsChroniclesDirectory)
{
    EXPECT_EQ(chl::storyArchiveDirectory("/arch", "a.b", "c/d"), fs::path("/arch/a.b/c%2Fd"));
    EXPECT_EQ(chl::chronicleArchiveDirectory("/arch", ".."), fs::path("/arch/%2E%2E"));
}

TEST_F(ChunkWriter, NamesThatJoinAlikeGetFilesOfTheirOwn)
{
    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
    chl::StoryChunk first = window(60, 1, 16, "a.b", "c");
    chl::StoryChunk second = window(60, 2, 16, "a", "b.c");
    ASSERT_GT(writer.writeStoryChunk(first), 0u);
    ASSERT_GT(writer.writeStoryChunk(second), 0u);

    EXPECT_EQ(windows(), (std::vector<std::string>{"a.b/c/60", "a/b.c/60"}));
}

TEST_F(ChunkWriter, NamesWithSlashesPercentSignsAndDotsAreWritten)
{
    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
    std::string published;
    chl::StoryChunk slash = window(60, 1, 16, "x/y", "..");
    chl::StoryChunk percent = window(60, 1, 16, "100%", ".");
    ASSERT_GT(writer.writeStoryChunk(slash, &published), 0u);
    EXPECT_EQ(fs::path(published).parent_path(), dir / "x%2Fy" / "%2E%2E");
    ASSERT_GT(writer.writeStoryChunk(percent), 0u);

    EXPECT_EQ(windows(), (std::vector<std::string>{"100%25/%2E/60", "x%2Fy/%2E%2E/60"}));
}

// A name is never used twice, even by a second write of the same window or by
// another writer of the same story: on NFS a name looked up while it was
// missing can stay "not found" after it comes back.
TEST_F(ChunkWriter, EveryWriteGetsANameOfItsOwn)
{
    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data", chl::StoryChunkWriter::writerTag("1"));
    chl::StoryChunkWriter other(dir.string(), "story_chunks", "data", chl::StoryChunkWriter::writerTag("2"));
    chl::StoryChunk first = window(60, 1, 16);
    chl::StoryChunk second = window(60, 2, 16);
    chl::StoryChunk third = window(60, 3, 16);
    std::string a, b, c;
    ASSERT_GT(writer.writeStoryChunk(first, &a), 0u);
    ASSERT_GT(writer.writeStoryChunk(second, &b), 0u);
    ASSERT_GT(other.writeStoryChunk(third, &c), 0u);

    EXPECT_EQ(windows(), (std::vector<std::string>{"C/S/60", "C/S/60", "C/S/60"}));
    EXPECT_NE(a, b);
    EXPECT_NE(a, c);
    EXPECT_NE(b, c);
    expectOneFilePerWrite(3);
}

TEST(ArchiveLayout, AWindowFileNameCarriesItsWriterAndSequence)
{
    std::string const tag = chl::StoryChunkWriter::writerTag("7");
    EXPECT_EQ(tag.rfind("7.", 0), 0u);
    EXPECT_EQ(tag, chl::StoryChunkWriter::writerTag("7")); // the same for the whole process
    std::string const name = chl::windowFileName(60ULL * 1000000000ULL, tag, 5, 42);
    EXPECT_EQ(name, "60." + tag + ".5.42.vlen.h5");
    chl::WindowFileName parsed;
    ASSERT_TRUE(chl::parseWindowFileName(name, parsed));
    EXPECT_EQ(parsed.start_second, 60u);
    EXPECT_EQ(parsed.recording_group, 7u);
    EXPECT_EQ(parsed.incarnation, 5u);
    EXPECT_EQ(parsed.sequence, 42u);
    ASSERT_TRUE(chl::parseWindowFileName(name + ".partial.host.1.0", parsed)); // a partial file of it
    EXPECT_EQ(parsed.incarnation, 5u);
    EXPECT_FALSE(chl::parseWindowFileName("60.vlen.h5", parsed));        // named before writer tags
    EXPECT_FALSE(chl::parseWindowFileName("60.7.1.42.vlen.h5", parsed)); // before incarnations
    EXPECT_TRUE(chl::isWindowFileName(name));
    EXPECT_TRUE(chl::isWindowFileName(name + ".partial.host.1.0"));
    EXPECT_TRUE(chl::isWindowFileName("60.vlen.h5")); // written before writer tags
    EXPECT_TRUE(chl::isWindowFileName("60.vlen.1.h5"));
    EXPECT_FALSE(chl::isWindowFileName("notes.txt"));
    EXPECT_FALSE(chl::isWindowFileName("c.s.60.vlen.h5")); // a flat name is not in a story directory
    EXPECT_FALSE(chl::isWindowFileName("60..1.vlen.h5"));
}

// A missing archive directory is a misconfiguration or an archive file system
// that is not mounted; creating it would put the archive on the local disk.
TEST_F(ChunkWriter, AMissingArchiveDirectoryIsNotCreated)
{
    chl::StoryChunkWriter writer((dir / "unmounted").string(), "story_chunks", "data");
    chl::StoryChunk chunk = window(60, 1, 16);

    EXPECT_EQ(writer.writeStoryChunk(chunk), 0u);
    EXPECT_FALSE(fs::exists(dir / "unmounted"));
}

// ---- fsync before a window is reported written -------------------------------
//
// The grapher reports a window written, and keepers drop their copies of its
// events, only once the window survives a power loss: its file is synced before
// it is moved into place, and the story directory after, so the new name is on
// disk too. The first window in a story directory also syncs the chronicle
// directory and the archive directory, which may hold the names of directories
// just created. A sync that fails counts as a failed write and leaves no file.

namespace
{
// A sync of the window file under its partial name, of any other file, or of a
// directory, named by its path relative to the archive directory ("." for the
// archive directory itself).
std::string const kPartialFile = "partial file";
std::string const kOtherFile = "other file";

// the running test's archive directory, which directory names are relative to
fs::path syncRoot;
// what each sync was called on, in order
std::vector<std::string> syncs;
std::mutex syncsMutex;
// the sync of this one fails with EIO
std::optional<std::string> failing;

int recordingFsync(int fd)
{
    struct stat st
    {
    };
    if(::fstat(fd, &st) != 0)
    {
        return -1;
    }
    char target[4096] = {};
    ssize_t const len = ::readlink(("/proc/self/fd/" + std::to_string(fd)).c_str(), target, sizeof(target) - 1);
    std::string const path(target, len > 0 ? len : 0);
    std::string synced;
    if(S_ISDIR(st.st_mode))
    {
        synced = fs::path(path).lexically_relative(syncRoot).string();
    }
    else
    {
        synced = path.find(".partial.") != std::string::npos ? kPartialFile : kOtherFile;
    }
    {
        std::lock_guard<std::mutex> lock(syncsMutex);
        syncs.push_back(synced);
    }
    if(failing && *failing == synced)
    {
        errno = EIO;
        return -1;
    }
    return ::fsync(fd);
}

class ChunkWriterSync: public ChunkWriter
{
protected:
    void SetUp() override
    {
        ChunkWriter::SetUp();
        syncRoot = fs::canonical(dir);
        syncs.clear();
        failing.reset();
        chl::setArchiveFsyncForTest(&recordingFsync);
    }

    void TearDown() override
    {
        chl::setArchiveFsyncForTest(nullptr);
        ChunkWriter::TearDown();
    }
};
} // namespace

TEST_F(ChunkWriterSync, WindowFileIsSyncedBeforeRename)
{
    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
    chl::StoryChunk chunk = window(60, 4, 16);

    ASSERT_GT(writer.writeStoryChunk(chunk), 0u);

    // the file while it still has its partial name, then the directory that
    // received its own name, then, for a new story, the directories above it
    EXPECT_EQ(syncs, (std::vector<std::string>{kPartialFile, "C/S", "C", "."}));
    EXPECT_EQ(windows(), (std::vector<std::string>{"C/S/60"}));
}

TEST_F(ChunkWriterSync, LaterWindowsOfAStorySyncOnlyTheStoryDirectory)
{
    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
    chl::StoryChunk first = window(60, 4, 16);
    chl::StoryChunk second = window(90, 4, 16);
    ASSERT_GT(writer.writeStoryChunk(first), 0u);
    syncs.clear();

    ASSERT_GT(writer.writeStoryChunk(second), 0u);

    EXPECT_EQ(syncs, (std::vector<std::string>{kPartialFile, "C/S"}));
    EXPECT_EQ(windows(), (std::vector<std::string>{"C/S/60", "C/S/90"}));
}

TEST_F(ChunkWriterSync, AnotherStoryOfTheChronicleSyncsTheParentsToo)
{
    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
    chl::StoryChunk first = window(60, 4, 16);
    chl::StoryChunk other = window(60, 4, 16, "C", "T");
    ASSERT_GT(writer.writeStoryChunk(first), 0u);
    syncs.clear();

    ASSERT_GT(writer.writeStoryChunk(other), 0u);

    EXPECT_EQ(syncs, (std::vector<std::string>{kPartialFile, "C/T", "C", "."}));
}

TEST_F(ChunkWriterSync, FileSyncFailureLeavesNoFile)
{
    failing = kPartialFile;
    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
    chl::StoryChunk chunk = window(60, 4, 16);

    EXPECT_EQ(writer.writeStoryChunk(chunk), 0u);

    EXPECT_TRUE(fileNames().empty()) << "left behind: " << fileNames().front();
    // never moved into place, so there was no directory to sync
    EXPECT_EQ(syncs, (std::vector<std::string>{kPartialFile}));
}

TEST_F(ChunkWriterSync, DirectorySyncFailureLeavesNoFile)
{
    failing = "C/S";
    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
    chl::StoryChunk chunk = window(60, 4, 16);
    std::string published = "unchanged";

    EXPECT_EQ(writer.writeStoryChunk(chunk, &published), 0u);

    EXPECT_TRUE(fileNames().empty()) << "left behind: " << fileNames().front();
    EXPECT_EQ(published, "unchanged");
    // the write stopped at the story directory's sync
    EXPECT_EQ(syncs, (std::vector<std::string>{kPartialFile, "C/S"}));
}

TEST_F(ChunkWriterSync, ParentSyncFailureLeavesNoFileAndIsRetried)
{
    // a chronicle of its own for each parent that fails
    for(auto const& [chronicle, parent]: {std::pair<std::string, std::string>{"C", "C"}, {"D", "."}})
    {
        SCOPED_TRACE("failing sync of " + parent);
        std::string const story_dir = chronicle + "/S";
        syncs.clear();
        failing = parent;
        chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
        chl::StoryChunk chunk = window(60, 4, 16, chronicle);
        std::string published = "unchanged";

        EXPECT_EQ(writer.writeStoryChunk(chunk, &published), 0u);

        EXPECT_TRUE(fs::is_empty(dir / story_dir));
        EXPECT_EQ(published, "unchanged");
        std::vector<std::string> expected{kPartialFile, story_dir, chronicle, "."};
        expected.resize(parent == "." ? 4 : 3);
        EXPECT_EQ(syncs, expected);

        // the next window of the story syncs both again
        failing.reset();
        syncs.clear();
        ASSERT_GT(writer.writeStoryChunk(chunk), 0u);
        EXPECT_EQ(syncs, (std::vector<std::string>{kPartialFile, story_dir, chronicle, "."}));
        EXPECT_EQ(std::distance(fs::directory_iterator(dir / story_dir), fs::directory_iterator()), 1);
    }
}

TEST_F(ChunkWriterSync, ARecreatedStoryDirectorySyncsTheParentsAgain)
{
    chl::StoryChunkWriter writer(dir.string(), "story_chunks", "data");
    chl::StoryChunk chunk = window(60, 4, 16);
    ASSERT_GT(writer.writeStoryChunk(chunk), 0u);
    // The chronicle's directories are moved away, and the next window creates
    // new ones whose names must reach the disk too. Moved rather than removed,
    // so the new story directory cannot get the old one's inode number.
    fs::rename(dir / "C", dir / "old");
    syncs.clear();

    ASSERT_GT(writer.writeStoryChunk(chunk), 0u);

    EXPECT_EQ(syncs, (std::vector<std::string>{kPartialFile, "C/S", "C", "."}));
}

TEST(FileSync, APathThatCannotBeOpenedReturnsItsErrno)
{
    EXPECT_EQ(chl::fsyncPath("/nonexistent/chronolog_file_sync_test"), ENOENT);
}

TEST(FileSync, FilesAndDirectoriesAreSyncedWithTheDefaultFunction)
{
    fs::path const dir = fs::temp_directory_path() / ("chronolog_file_sync_test_" + std::to_string(::getpid()));
    fs::create_directories(dir);
    std::ofstream(dir / "f") << "x";

    EXPECT_EQ(chl::fsyncPath((dir / "f").string()), 0);
    EXPECT_EQ(chl::fsyncPath(dir.string()), 0);
    fs::remove_all(dir);
}
