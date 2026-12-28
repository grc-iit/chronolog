#include <chrono>
#include <unistd.h>
#include <memory>
#include <mutex>
#include <string>
#include <map>
#include <vector>

#include <chrono_monitor.h>
#include <chronolog_errcode.h>
#include <ClientRegistryManager.h>
#include <ChronicleMetaDirectory.h>
#include <city.h>

namespace chl = chronolog;

ChronicleMetaDirectory::ChronicleMetaDirectory(chl::VisorCatalogStore& store)
    : store_(store)
{
    LOG_DEBUG("[ChronicleMetaDirectory] Constructor is called. Object created at {} in thread PID={}",
              static_cast<const void*>(this),
              getpid());
    chronicleMap_ = new std::unordered_map<uint64_t, Chronicle*>();
}

ChronicleMetaDirectory::~ChronicleMetaDirectory()
{
    for(auto& entry: *chronicleMap_) delete entry.second;
    delete chronicleMap_;
}

int ChronicleMetaDirectory::load(chl::CatalogSnapshot const& snapshot)
{
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    if(!chronicleMap_->empty())
    {
        LOG_ERROR("[ChronicleMetaDirectory] Refusing to load the catalog into a directory that is not empty");
        return chronolog::CL_ERR_UNKNOWN;
    }
    auto fail = [&]
    {
        for(auto& entry: *chronicleMap_) delete entry.second;
        chronicleMap_->clear();
        storedRecordings_.clear();
        confirmedChronicles_.clear();
        if(clientRegistryManager_ != nullptr)
            clientRegistryManager_->clear();
        return chronolog::CL_ERR_UNKNOWN;
    };
    for(auto const& row: snapshot.chronicles)
    {
        if(!chl::catalogIdsMatch(row))
        {
            LOG_ERROR("[ChronicleMetaDirectory] ChronicleName={} has mismatched id {} in the catalog",
                      row.name,
                      row.id);
            return fail();
        }
        auto chronicle = std::make_unique<Chronicle>();
        chronicle->setName(row.name);
        chronicle->setCid(row.id);
        if(!chronicleMap_->emplace(row.id, chronicle.get()).second)
        {
            LOG_ERROR("[ChronicleMetaDirectory] Duplicate ChronicleName={} with id {} in the catalog",
                      row.name,
                      row.id);
            return fail();
        }
        chronicle.release(); // The directory owns the inserted chronicle.
        if(row.destroyPending == chl::DestroyPending::Confirmed)
            confirmedChronicles_.insert(row.id);
    }
    std::unordered_map<StoryId, Story*> loadedStories;
    for(auto const& row: snapshot.stories)
    {
        auto chronicleRecord = chronicleMap_->find(chl::catalogChronicleIdOf(row.chronicle));
        auto added = !chl::catalogIdsMatch(row) || chronicleRecord == chronicleMap_->end()
                             ? std::pair<int, Story*>(chronolog::CL_ERR_NOT_EXIST, nullptr)
                             : chronicleRecord->second->addStory(row.story);
        if(added.first != chronolog::CL_SUCCESS || added.second == nullptr)
        {
            LOG_ERROR("[ChronicleMetaDirectory] Cannot load StoryName={} of ChronicleName={} from the catalog",
                      row.story,
                      row.chronicle);
            return fail();
        }
        loadedStories.emplace(row.id, added.second);
    }
    // The client registry is rebuilt after the stories: a client's record
    // points at the Story objects the directory owns.
    if((!snapshot.clients.empty() || !snapshot.acquisitions.empty()) && clientRegistryManager_ == nullptr)
    {
        LOG_ERROR("[ChronicleMetaDirectory] Cannot load clients from the catalog without a client registry");
        return fail();
    }
    for(auto const& row: snapshot.clients)
        if(clientRegistryManager_->add_loaded_client(row.client) != chronolog::CL_SUCCESS)
        {
            LOG_ERROR("[ChronicleMetaDirectory] Cannot load ClientID={} from the catalog", row.client);
            return fail();
        }
    for(auto const& row: snapshot.acquisitions)
    {
        auto story = loadedStories.find(row.story);
        ClientInfo* info = clientRegistryManager_->get_client_info(row.client);
        StoryId sid = row.story;
        if(story == loadedStories.end() || info == nullptr ||
           clientRegistryManager_->add_story_acquisition(row.client, sid, story->second) != chronolog::CL_SUCCESS)
        {
            LOG_ERROR("[ChronicleMetaDirectory] Cannot load the acquisition of StoryID={} by ClientID={} from the "
                      "catalog",
                      row.story,
                      row.client);
            return fail();
        }
        story->second->incrementAcquisitionCount();
        story->second->addAcquirerClient(row.client, info);
    }
    for(auto const& row: snapshot.recordings) storedRecordings_[row.story] = row;
    LOG_DEBUG("[ChronicleMetaDirectory] Loaded {} chronicles, {} stories, {} clients and {} acquisitions from the "
              "catalog",
              snapshot.chronicles.size(),
              snapshot.stories.size(),
              snapshot.clients.size(),
              snapshot.acquisitions.size());
    return chronolog::CL_SUCCESS;
}

/**
 * Create a Chronicle
 * @param name: name of the Chronicle
 * @return chronolog::CL_SUCCESS if succeed to create the Chronicle \n
 *         chronolog::CL_ERR_CHRONICLE_EXISTS if a Chronicle with the same name already exists \n
 *         chronolog::CL_ERR_UNKNOWN otherwise
 */
int ChronicleMetaDirectory::create_chronicle(const std::string& name)
{
    LOG_DEBUG("[ChronicleMetaDirectory] Creating Chronicle Name={}", name.c_str());
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    /* Check if Chronicle already exists, fail if true */
    uint64_t cid;
    cid = CityHash64(name.c_str(), name.length());
    auto chronicleMapRecord = chronicleMap_->find(cid);
    if(chronicleMapRecord != chronicleMap_->end())
    {
        LOG_WARNING("[ChronicleMetaDirectory] A Chronicle with the same ChronicleName={} already exists", name.c_str());
        return chronolog::CL_ERR_CHRONICLE_EXISTS;
    }
    int stored = store_.insertChronicle(cid, name);
    if(stored != chronolog::CL_SUCCESS)
    {
        LOG_ERROR("[ChronicleMetaDirectory] Cannot store ChronicleName={} in the catalog: {}", name.c_str(), stored);
        return chronolog::CL_ERR_UNKNOWN;
    }
    auto* pChronicle = new Chronicle();
    pChronicle->setName(name);
    pChronicle->setCid(cid);
    auto res = chronicleMap_->emplace(cid, pChronicle);
    if(res.second)
    {
        LOG_DEBUG("[ChronicleMetaDirectory] ChronicleName={} is created", name.c_str());
        return chronolog::CL_SUCCESS;
    }
    else
    {
        LOG_ERROR("[ChronicleMetaDirectory] Fail to create ChronicleName={}", name.c_str());
        return chronolog::CL_ERR_UNKNOWN;
    }
}

/**
 * Destroy a Chronicle \n
 * No need to check its Stories. Users are required to release all Stories before releasing a Chronicle
 * @param name: name of the Chronicle
 * @return chronolog::CL_SUCCESS if succeed to destroy the Chronicle \n
 *         chronolog::CL_ERR_NOT_EXIST if the Chronicle does not exist \n
 *         chronolog::CL_ERR_ACQUIRED if the Chronicle is acquired by others and cannot be destroyed \n
 *         chronolog::CL_ERR_UNKNOWN otherwise
 */
int ChronicleMetaDirectory::destroy_chronicle(const std::string& name)
{
    LOG_DEBUG("[ChronicleMetaDirectory] Destroying ChronicleName={}", name.c_str());
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    /* First check if Chronicle exists, fail if false */
    uint64_t cid;
    cid = CityHash64(name.c_str(), name.length());
    auto chronicleMapRecord = chronicleMap_->find(cid);
    if(chronicleMapRecord != chronicleMap_->end())
    {
        /* Check if Chronicle is acquired by checking if each of its Story is acquired, fail if true */
        Chronicle* pChronicle = chronicleMapRecord->second;
        auto storyMap = pChronicle->getStoryMap();
        int ret = chronolog::CL_SUCCESS;
        for(auto storyMapRecord: storyMap)
        {
            Story* pStory = storyMapRecord.second;
            if(!pStory->getAcquirerMap().empty())
            {
                ret = chronolog::CL_ERR_ACQUIRED;
                for(const auto& acquirerMapRecord: pStory->getAcquirerMap())
                {
                    LOG_DEBUG(
                            "[ChronicleMetaDirectory] StoryID={} in Chronicle Name={} is still acquired by ClientID={}",
                            pStory->getSid(),
                            name.c_str(),
                            acquirerMapRecord.first);
                }
            }
        }
        if(ret != chronolog::CL_SUCCESS)
        {
            return ret;
        }
        if(pChronicle->getAcquisitionCount() != 0)
        {
            LOG_ERROR("[ChronicleMetaDirectory] Something is wrong, no Story is being acquired, but ChronicleName={}'s "
                      "AcquisitionCount is not 0",
                      name.c_str());
            return chronolog::CL_ERR_UNKNOWN;
        }
        /* No Stories in Chronicle is acquired, ready to destroy. A row already
         * gone from the catalog counts as deleted. */
        int stored = store_.deleteChronicle(cid);
        if(stored != chronolog::CL_SUCCESS && stored != chronolog::CL_ERR_NOT_EXIST)
        {
            LOG_ERROR("[ChronicleMetaDirectory] Cannot delete ChronicleName={} from the catalog: {}",
                      name.c_str(),
                      stored);
            return chronolog::CL_ERR_UNKNOWN;
        }
        delete pChronicle;
        confirmedChronicles_.erase(cid);
        auto nErased = chronicleMap_->erase(cid);
        if(nErased == 1)
        {
            LOG_DEBUG("[ChronicleMetaDirectory] ChronicleName={} is destroyed", name.c_str());
            return chronolog::CL_SUCCESS;
        }
        else
        {
            LOG_ERROR("[ChronicleMetaDirectory] Fail to destroy ChronicleName={}", name.c_str());
            return chronolog::CL_ERR_UNKNOWN;
        }
    }
    else
    {
        LOG_WARNING("[ChronicleMetaDirectory] ChronicleName={} does not exist", name.c_str());
        return chronolog::CL_ERR_NOT_EXIST;
    }
}


/**
 * Destroy a Story
 * @param chronicle_name: name of the Chronicle that the Story belongs to
 * @param story_name: name of the Story
 * @return chronolog::CL_SUCCESS if succeed to destroy the Story \n
 *         chronolog::CL_ERR_ACQUIRED if the Story is acquired by others and cannot be destroyed \n
 *         chronolog::CL_ERR_NOT_EXIST if the Chronicle does not exist \n
 *         chronolog::CL_ERR_UNKNOWN otherwise
 */
int ChronicleMetaDirectory::destroy_story(std::string const& chronicle_name, const std::string& story_name)
{
    LOG_DEBUG("[ChronicleMetaDirectory] Destroying StoryName={} in ChronicleName={}",
              story_name.c_str(),
              chronicle_name.c_str());
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    /* First check if Chronicle exists, fail if false */
    uint64_t cid;
    cid = CityHash64(chronicle_name.c_str(), chronicle_name.length());
    auto chronicleMapRecord = chronicleMap_->find(cid);
    if(chronicleMapRecord != chronicleMap_->end())
    {
        Chronicle* pChronicle = chronicleMap_->find(cid)->second;
        /* Then check if Story exists, fail if false */
        uint64_t sid = pChronicle->getStoryId(story_name);
        if(sid == 0)
        {
            LOG_WARNING("[ChronicleMetaDirectory] StoryID={} StoryName={} does not exist", sid, story_name.c_str());
            return chronolog::CL_ERR_NOT_EXIST;
        }
        /* Then check if Story is acquired, fail if true */
        Story* pStory = pChronicle->getStoryMap().at(sid);
        if(!pStory->getAcquirerMap().empty())
        {
            for(const auto& acquirerMapRecord: pStory->getAcquirerMap())
            {
                LOG_DEBUG("[ChronicleMetaDirectory] StoryID={} in ChronicleName={} is still acquired by client_id={}",
                          pStory->getSid(),
                          chronicle_name.c_str(),
                          acquirerMapRecord.first);
            }
            return chronolog::CL_ERR_ACQUIRED;
        }
        if(pStory->getAcquisitionCount() != 0)
            return chronolog::CL_ERR_ACQUIRED;
        /* A row already gone from the catalog counts as deleted */
        int stored = store_.deleteStory(sid);
        if(stored != chronolog::CL_SUCCESS && stored != chronolog::CL_ERR_NOT_EXIST)
        {
            LOG_ERROR("[ChronicleMetaDirectory] Cannot delete StoryName={} in ChronicleName={} from the catalog: {}",
                      story_name.c_str(),
                      chronicle_name.c_str(),
                      stored);
            return chronolog::CL_ERR_UNKNOWN;
        }
        /* Ask the Chronicle to destroy the Story */
        auto res = pChronicle->removeStory(chronicle_name, story_name);
        if(res != chronolog::CL_SUCCESS)
        {
            LOG_ERROR("[ChronicleMetaDirectory] Fail to remove StoryName={} in ChronicleName={}",
                      story_name.c_str(),
                      chronicle_name.c_str());
        }
        return res;
    }
    else
    {
        LOG_WARNING("[ChronicleMetaDirectory] ChronicleName={} does not exist", chronicle_name.c_str());
        return chronolog::CL_ERR_NOT_EXIST;
    }
}

bool ChronicleMetaDirectory::has_story(std::string const& chronicle_name, std::string const& story_name)
{
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    auto chronicleMapRecord = chronicleMap_->find(chl::catalogChronicleIdOf(chronicle_name));
    return chronicleMapRecord != chronicleMap_->end() && chronicleMapRecord->second->hasStory(story_name);
}

/**
 * Prepare the acquisition of a Story: store a new Story, add no hold
 * @param client_id: ClientID to acquire the Story
 * @param chronicle_name: name of the Chronicle that the Story belongs to
 * @param story_name: name of the Story
 * @param story_id to populate with the story_id assigned to the story
 * @param create: whether a Story that does not exist is created
 * @return chronolog::CL_SUCCESS if the client may acquire the Story \n
 *         chronolog::CL_ERR_ACQUIRED if the client holds the Story already \n
 *         chronolog::CL_ERR_NOT_EXIST if the Chronicle does not exist, or the Story when create is false \n
 *         chronolog::CL_ERR_UNKNOWN otherwise
 */
int ChronicleMetaDirectory::prepare_acquisition(chl::ClientId const& client_id,
                                                const std::string& chronicle_name,
                                                const std::string& story_name,
                                                StoryId& story_id,
                                                bool create)
{
    LOG_DEBUG("[ChronicleMetaDirectory] ClientID={} acquiring StoryName={} in ChronicleName={}",
              client_id,
              story_name.c_str(),
              chronicle_name.c_str());

    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    /* First check if Chronicle exists, fail if false */
    uint64_t cid;
    cid = CityHash64(chronicle_name.c_str(), chronicle_name.length());
    auto chronicleMapRecord = chronicleMap_->find(cid);
    if(chronicleMapRecord == chronicleMap_->end())
    {
        LOG_WARNING("[ChronicleMetaDirectory] ChronicleName={} does not exist", chronicle_name.c_str());
        return chronolog::CL_ERR_NOT_EXIST;
    }
    Chronicle* pChronicle = chronicleMapRecord->second;
    /* A new Story is stored in the catalog before it is added */
    if(!pChronicle->hasStory(story_name))
    {
        if(!create)
        {
            LOG_DEBUG("[ChronicleMetaDirectory] StoryName={} in ChronicleName={} does not exist",
                      story_name.c_str(),
                      chronicle_name.c_str());
            return chronolog::CL_ERR_NOT_EXIST;
        }
        int stored =
                store_.insertStory(Chronicle::storyIdOf(chronicle_name, story_name), cid, chronicle_name, story_name);
        if(stored != chronolog::CL_SUCCESS)
        {
            LOG_ERROR("[ChronicleMetaDirectory] Cannot store StoryName={} in ChronicleName={} in the catalog: {}",
                      story_name.c_str(),
                      chronicle_name.c_str(),
                      stored);
            return chronolog::CL_ERR_UNKNOWN;
        }
    }
    /* Then check if Story already_acquired_by_this_client, fail if false */
    auto ret = pChronicle->addStory(story_name);
    if(ret.first != chronolog::CL_SUCCESS)
    {
        return ret.first;
    }
    Story* pStory = ret.second;
    /* Last check if this client has acquired this Story already: change nothing, report its id */
    auto acquirerMap = pStory->getAcquirerMap();
    auto acquirerMapRecord = acquirerMap.find(client_id);
    if(acquirerMapRecord != acquirerMap.end())
    {
        LOG_DEBUG("[ChronicleMetaDirectory] StoryName={} has already been acquired by ClientID={}",
                  story_name.c_str(),
                  client_id);
        story_id = pStory->getSid();
        return chronolog::CL_ERR_ACQUIRED;
    }

    story_id = pStory->getSid();
    return chronolog::CL_SUCCESS;
}

int ChronicleMetaDirectory::add_acquisition(chl::ClientId const& client_id,
                                            const std::string& chronicle_name,
                                            const std::string& story_name,
                                            chl::RecordingGroupId group,
                                            uint32_t lease_secs)
{
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    auto chronicleRecord = chronicleMap_->find(chl::catalogChronicleIdOf(chronicle_name));
    if(chronicleRecord == chronicleMap_->end())
        return chronolog::CL_ERR_NOT_EXIST;
    Chronicle* pChronicle = chronicleRecord->second;
    uint64_t sid = pChronicle->getStoryId(story_name);
    if(sid == 0)
        return chronolog::CL_ERR_NOT_EXIST;
    Story* pStory = pChronicle->getStoryMap().at(sid);
    if(pStory->isAcquiredByClient(client_id))
        return chronolog::CL_ERR_ACQUIRED;
    ClientInfo* clientInfo = clientRegistryManager_->get_client_info(client_id);
    if(clientInfo == nullptr)
        return chronolog::CL_ERR_NO_CONNECTION;
    int stored = store_.insertAcquisition(chl::CatalogAcquisition{sid, client_id, group, lease_secs});
    if(stored != chronolog::CL_SUCCESS)
    {
        LOG_ERROR("[ChronicleMetaDirectory] Cannot store the acquisition of StoryName={} in ChronicleName={} by "
                  "ClientID={} in the catalog: {}",
                  story_name.c_str(),
                  chronicle_name.c_str(),
                  client_id,
                  stored);
        return chronolog::CL_ERR_UNKNOWN;
    }
    pStory->incrementAcquisitionCount();
    pStory->addAcquirerClient(client_id, clientInfo);
    clientRegistryManager_->add_story_acquisition(client_id, sid, pStory);
    return chronolog::CL_SUCCESS;
}

namespace
{
// KeeperIdCard's operator== is in the global namespace, which std::vector's
// comparison does not find.
bool sameRecording(chl::CatalogRecording const& a, chl::CatalogRecording const& b)
{
    if(a.story != b.story || a.group != b.group || !(a.player == b.player) || a.keepers.size() != b.keepers.size())
        return false;
    for(std::size_t i = 0; i < a.keepers.size(); ++i)
        if(!::operator==(a.keepers[i], b.keepers[i]))
            return false;
    return true;
}
} // namespace

int ChronicleMetaDirectory::store_recording(chl::CatalogRecording const& recording)
{
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    auto stored = storedRecordings_.find(recording.story);
    if(stored != storedRecordings_.end() && sameRecording(stored->second, recording))
        return chronolog::CL_SUCCESS;
    int status = store_.upsertRecording(recording);
    if(status != chronolog::CL_SUCCESS)
    {
        LOG_ERROR("[ChronicleMetaDirectory] Cannot store the roster of StoryID={} in the catalog: {}",
                  recording.story,
                  status);
        return chronolog::CL_ERR_UNKNOWN;
    }
    storedRecordings_[recording.story] = recording;
    return chronolog::CL_SUCCESS;
}

int ChronicleMetaDirectory::release_hold_locked(Story* pStory, chl::ClientId const& client_id, bool& was_last_acquirer)
{
    /* Decrement AcquisitionCount; the post-decrement value tells the caller
     * whether other clients still hold the story. The recording group must
     * only be told to stop when the last acquirer releases. */
    uint64_t sid = pStory->getSid();
    uint64_t remaining_acquirers = pStory->decrementAcquisitionCount();
    was_last_acquirer = (remaining_acquirers == 0);
    /* The store deleted the roster with the last acquisition */
    if(was_last_acquirer)
        storedRecordings_.erase(sid);
    /* Remove this client from acquirerClientList of the Story */
    pStory->removeAcquirerClient(client_id);
    /* Remove this Story from acquiredStoryMap for this client */
    return clientRegistryManager_->remove_story_acquisition(client_id, sid);
}

/**
 * Release a Story
 * @param client_id: ClientID to release the Story
 * @param chronicle_name: name of the Chronicle that the Story belongs to
 * @param story_name: name of the Story
 * @param story_id to populate with the story_id assigned to the story
 * @return chronolog::CL_SUCCESS if succeed to destroy the Story \n
 *         chronolog::CL_ERR_NOT_EXIST if the Chronicle does not exist \n
 *         chronolog::CL_ERR_UNKNOWN otherwise
 */
int ChronicleMetaDirectory::release_story(chl::ClientId const& client_id,
                                          const std::string& chronicle_name,
                                          const std::string& story_name,
                                          StoryId& story_id,
                                          bool& was_last_acquirer,
                                          StoryId expected_story_id,
                                          std::vector<chl::CatalogPendingStop> const& stops)
{
    was_last_acquirer = false;
    LOG_DEBUG("[ChronicleMetaDirectory] ClientID={} releasing StoryName={} in ChronicleName={}",
              client_id,
              story_name.c_str(),
              chronicle_name.c_str());
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    /* First check if Chronicle exists, fail if false */
    uint64_t cid;
    cid = CityHash64(chronicle_name.c_str(), chronicle_name.length());
    int ret = chronolog::CL_ERR_NOT_EXIST;
    auto chronicleRecord = chronicleMap_->find(cid);
    if(chronicleRecord != chronicleMap_->end())
    {
        Chronicle* pChronicle = chronicleRecord->second;
        /* Then check if Story exists, fail if false */
        uint64_t sid = pChronicle->getStoryId(story_name);
        if(expected_story_id != 0 && sid != expected_story_id)
            return chronolog::CL_ERR_OUTCOME_UNCONFIRMED;
        if(sid == 0)
        {
            return chronolog::CL_ERR_NOT_EXIST;
        }
        Story* pStory = pChronicle->getStoryMap().find(sid)->second;
        /* Check if this client actually acquired this Story before, fail if false */
        auto acquirerMap = pChronicle->getStoryMap().at(sid)->getAcquirerMap();
        auto acquirerMapRecord = acquirerMap.find(client_id);
        if(acquirerMapRecord != acquirerMap.end())
        {
            /* All checks passed and entry found: the row goes first. A row
             * already gone from the catalog counts as deleted. */
            int stored = store_.deleteAcquisition(sid, client_id, stops);
            if(stored != chronolog::CL_SUCCESS && stored != chronolog::CL_ERR_NOT_EXIST)
            {
                LOG_ERROR("[ChronicleMetaDirectory] Cannot delete the acquisition of StoryName={} in ChronicleName={} "
                          "by ClientID={} from the catalog: {}",
                          story_name.c_str(),
                          chronicle_name.c_str(),
                          client_id,
                          stored);
                return chronolog::CL_ERR_UNKNOWN;
            }
            story_id = pStory->getSid();
            ret = release_hold_locked(pStory, client_id, was_last_acquirer);
            if(ret != chronolog::CL_SUCCESS)
            {
                return ret;
            }
        }
        else
        {
            LOG_DEBUG("[ChronicleMetaDirectory] StoryName={} is not acquired by ClientID={}, cannot release",
                      story_name.c_str(),
                      client_id);
            ret = chronolog::CL_ERR_NOT_ACQUIRED;
        }
    }
    return ret;
}

int ChronicleMetaDirectory::evaluate_story_destroy(std::string const& chronicle_name,
                                                   std::string const& story_name,
                                                   chl::ClientId const& requester_client_id,
                                                   StoryId& story_id,
                                                   bool& caller_holds_it)
{
    caller_holds_it = false;
    story_id = 0;

    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    uint64_t cid = CityHash64(chronicle_name.c_str(), chronicle_name.length());
    auto chronicleRecord = chronicleMap_->find(cid);
    if(chronicleRecord == chronicleMap_->end())
    {
        return chronolog::CL_ERR_NOT_EXIST;
    }
    Chronicle* pChronicle = chronicleRecord->second;
    uint64_t sid = pChronicle->getStoryId(story_name);
    if(sid == 0)
    {
        return chronolog::CL_ERR_NOT_EXIST;
    }
    Story* pStory = pChronicle->getStoryMap().at(sid);
    story_id = sid;

    auto& acquirerMap = pStory->getAcquirerMap();
    for(auto const& entry: acquirerMap)
    {
        if(entry.first != requester_client_id)
        {
            // Some other client holds the story; destroy must be refused.
            return chronolog::CL_ERR_ACQUIRED;
        }
    }
    caller_holds_it = !acquirerMap.empty();
    return chronolog::CL_SUCCESS;
}

int ChronicleMetaDirectory::evaluate_chronicle_destroy(
        std::string const& chronicle_name,
        chl::ClientId const& requester_client_id,
        std::vector<std::pair<StoryId, std::string>>& stories_to_auto_release)
{
    stories_to_auto_release.clear();

    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    uint64_t cid = CityHash64(chronicle_name.c_str(), chronicle_name.length());
    auto chronicleRecord = chronicleMap_->find(cid);
    if(chronicleRecord == chronicleMap_->end())
    {
        return chronolog::CL_ERR_NOT_EXIST;
    }
    Chronicle* pChronicle = chronicleRecord->second;

    for(auto const& storyMapRecord: pChronicle->getStoryMap())
    {
        Story* pStory = storyMapRecord.second;
        if(pStory == nullptr)
        {
            continue;
        }
        auto& acquirerMap = pStory->getAcquirerMap();
        bool sole_caller = !acquirerMap.empty();
        for(auto const& entry: acquirerMap)
        {
            if(entry.first != requester_client_id)
            {
                return chronolog::CL_ERR_ACQUIRED;
            }
        }
        if(sole_caller)
        {
            stories_to_auto_release.emplace_back(pStory->getSid(), pStory->getName());
        }
    }
    return chronolog::CL_SUCCESS;
}

int ChronicleMetaDirectory::disconnect_client(chl::ClientId const& client_id,
                                              std::vector<StoryId>& released_with_no_acquirers_left,
                                              std::vector<chl::CatalogPendingStop> const& stops)
{
    released_with_no_acquirers_left.clear();
    if(clientRegistryManager_ == nullptr)
    {
        return chronolog::CL_ERR_UNKNOWN;
    }

    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    // The client's row and its acquisitions go in one transaction, before
    // any hold is released. A client the catalog does not know has no rows.
    int stored = store_.deleteClient(client_id, stops);
    if(stored != chronolog::CL_SUCCESS && stored != chronolog::CL_ERR_NOT_EXIST)
    {
        LOG_ERROR("[ChronicleMetaDirectory] Cannot delete ClientID={} and its acquisitions from the catalog: {}",
                  client_id,
                  stored);
        return chronolog::CL_ERR_UNKNOWN;
    }

    // Snapshot under the ClientRegistryManager's mutex; the releases below
    // change acquiredStoryList_ through the manager.
    std::vector<std::pair<uint64_t, Story*>> snapshot;
    int snapshot_ret = clientRegistryManager_->get_acquired_stories_snapshot(client_id, snapshot);
    if(snapshot_ret == chronolog::CL_ERR_NOT_EXIST)
    {
        // Nothing to release if the client has no record (e.g. already disconnected).
        return chronolog::CL_SUCCESS;
    }
    if(snapshot_ret != chronolog::CL_SUCCESS)
    {
        return snapshot_ret;
    }
    released_with_no_acquirers_left.reserve(snapshot.size());

    // A held story cannot be destroyed, so each Story is still in the directory.
    for(auto& [sid, pStory]: snapshot)
    {
        if(pStory == nullptr || !pStory->isAcquiredByClient(client_id))
        {
            continue;
        }
        bool was_last_acquirer = false;
        int ret = release_hold_locked(pStory, client_id, was_last_acquirer);
        if(ret == chronolog::CL_SUCCESS)
        {
            // Only report ids whose last acquirer was this client. If other
            // clients still hold the story, the recording group must keep going.
            if(was_last_acquirer)
            {
                released_with_no_acquirers_left.push_back(sid);
            }
        }
        else
        {
            LOG_WARNING("[ChronicleMetaDirectory] Failed to auto-release StoryID={} for ClientID={}: rc={}",
                        sid,
                        client_id,
                        ret);
        }
    }

    return chronolog::CL_SUCCESS;
}

int ChronicleMetaDirectory::destroy_story_pending(std::string const& chronicle_name,
                                                  std::string const& story_name,
                                                  std::vector<chl::RecordingGroupId> const& unregistered,
                                                  std::vector<chl::CatalogPendingDestroy>& rows)
{
    rows.clear();
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    StoryId sid = Chronicle::storyIdOf(chronicle_name, story_name);
    int stored = store_.destroyStoryPending(sid, chronicle_name, story_name, unregistered);
    if(stored != chronolog::CL_SUCCESS)
    {
        LOG_ERROR("[ChronicleMetaDirectory] Cannot set destroy_pending on StoryName={} in ChronicleName={} in the "
                  "catalog: {}",
                  story_name.c_str(),
                  chronicle_name.c_str(),
                  stored);
        return chronolog::CL_ERR_UNKNOWN;
    }
    for(auto group: unregistered) rows.push_back(chl::CatalogPendingDestroy{sid, chronicle_name, story_name, group});
    return chronolog::CL_SUCCESS;
}

int ChronicleMetaDirectory::destroy_chronicle_pending(std::string const& chronicle_name,
                                                      std::vector<chl::RecordingGroupId> const& unregistered,
                                                      std::vector<chl::CatalogPendingDestroy>& rows)
{
    rows.clear();
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    uint64_t cid = chl::catalogChronicleIdOf(chronicle_name);
    int stored = store_.destroyChroniclePending(cid, unregistered);
    if(stored != chronolog::CL_SUCCESS)
    {
        LOG_ERROR("[ChronicleMetaDirectory] Cannot set destroy_pending on ChronicleName={} in the catalog: {}",
                  chronicle_name.c_str(),
                  stored);
        return chronolog::CL_ERR_UNKNOWN;
    }
    // The store set the flag back to Unconfirmed.
    confirmedChronicles_.erase(cid);
    auto chronicleRecord = chronicleMap_->find(cid);
    if(chronicleRecord != chronicleMap_->end())
        for(auto const& [sid, pStory]: chronicleRecord->second->getStoryMap())
            for(auto group: unregistered)
                rows.push_back(chl::CatalogPendingDestroy{sid, chronicle_name, pStory->getName(), group});
    return chronolog::CL_SUCCESS;
}

chl::CatalogDestroyConfirmation ChronicleMetaDirectory::confirm_story_destroy(std::string const& chronicle_name,
                                                                              std::string const& story_name)
{
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    auto stored = store_.setDestroyConfirmed(Chronicle::storyIdOf(chronicle_name, story_name));
    if(stored.status == chronolog::CL_SUCCESS || stored.status == chronolog::CL_ERR_NOT_EXIST)
        return stored;
    LOG_ERROR("[ChronicleMetaDirectory] Cannot confirm the destroy of StoryName={} in ChronicleName={} in the "
              "catalog: {}",
              story_name.c_str(),
              chronicle_name.c_str(),
              stored.status);
    return {chronolog::CL_ERR_UNKNOWN};
}

chl::CatalogDestroyConfirmation ChronicleMetaDirectory::confirm_chronicle_destroy(std::string const& chronicle_name)
{
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    uint64_t cid = chl::catalogChronicleIdOf(chronicle_name);
    auto stored = store_.setChronicleDestroyConfirmed(cid);
    if(stored.status == chronolog::CL_SUCCESS && stored.hasPendingRows)
        confirmedChronicles_.insert(cid);
    if(stored.status == chronolog::CL_SUCCESS || stored.status == chronolog::CL_ERR_NOT_EXIST)
        return stored;
    LOG_ERROR("[ChronicleMetaDirectory] Cannot confirm the destroy of ChronicleName={} in the catalog: {}",
              chronicle_name.c_str(),
              stored.status);
    return {chronolog::CL_ERR_UNKNOWN};
}

bool ChronicleMetaDirectory::chronicle_destroy_confirmed(std::string const& chronicle_name)
{
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    return confirmedChronicles_.count(chl::catalogChronicleIdOf(chronicle_name)) != 0;
}

int ChronicleMetaDirectory::delete_pending_destroy(StoryId story_id, chl::RecordingGroupId group)
{
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    auto deleted = chl::PendingDestroyDeleted::Row;
    int stored = store_.deletePendingDestroy(story_id, group, &deleted);
    if(stored != chronolog::CL_SUCCESS)
        return stored;
    if(deleted == chl::PendingDestroyDeleted::Row)
        return chronolog::CL_SUCCESS;
    for(auto it = chronicleMap_->begin(); it != chronicleMap_->end(); ++it)
    {
        Chronicle* pChronicle = it->second;
        auto story = pChronicle->getStoryMap().find(story_id);
        if(story == pChronicle->getStoryMap().end())
            continue;
        if(deleted == chl::PendingDestroyDeleted::StoryAndChronicle)
        {
            LOG_INFO("[ChronicleMetaDirectory] ChronicleName={} is destroyed: the last grapher reported it",
                     pChronicle->getName());
            confirmedChronicles_.erase(it->first);
            delete pChronicle;
            chronicleMap_->erase(it);
        }
        else
        {
            LOG_INFO("[ChronicleMetaDirectory] StoryName={} in ChronicleName={} is destroyed: the last grapher "
                     "reported it",
                     story->second->getName(),
                     pChronicle->getName());
            std::string name = story->second->getName();
            pChronicle->removeStory(pChronicle->getName(), name);
        }
        break;
    }
    return chronolog::CL_SUCCESS;
}

/**
 * Show all the Chronicles names
 * @param client_id: Client ID
 * @return a vector of the names of all Chronicles
 */
int ChronicleMetaDirectory::show_chronicles(std::vector<std::string>& chronicle_names)
{
    chronicle_names.clear();

    std::lock_guard<std::mutex> lock(g_chronicleMetaDirectoryMutex_);
    for(auto& [key, value]: *chronicleMap_) { chronicle_names.emplace_back(value->getName()); }
    return chronolog::CL_SUCCESS;
}

/**
 * Show all the Stories names in a Chronicle
 * @param client_id: Client ID
 * @param chronicle_name: name of the Chronicle
 * @return a vector of the names of given Chronicle \n
 *         empty vector if Chronicle does not exist
 */

int ChronicleMetaDirectory::show_stories(const std::string& chronicle_name, std::vector<std::string>& story_names)
{
    story_names.clear();

    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);

    /* First check if Chronicle exists, fail if false */

    uint64_t cid;
    cid = CityHash64(chronicle_name.c_str(), chronicle_name.length());
    auto chronicleMapRecord = chronicleMap_->find(cid);
    if(chronicleMapRecord == chronicleMap_->end())
    {
        return chronolog::CL_ERR_NOT_EXIST;
    }

    Chronicle* pChronicle = chronicleMap_->find(cid)->second;

    LOG_DEBUG("[ChronicleMetaDirectory] Chronicle at {}", static_cast<void*>(&(*pChronicle)));
    for(auto& [key, value]: pChronicle->getStoryMap())
    {
        std::string story_name = value->getName();
        story_names.emplace_back(story_name);
    }
    return chronolog::CL_SUCCESS;
}
