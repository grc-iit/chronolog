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
    auto rejectSnapshot = [&]
    {
        for(auto& entry: *chronicleMap_) delete entry.second;
        chronicleMap_->clear();
        return chronolog::CL_ERR_UNKNOWN;
    };
    for(auto const& row: snapshot.chronicles)
    {
        if(!chl::catalogIdsMatch(row))
        {
            LOG_ERROR("[ChronicleMetaDirectory] ChronicleName={} has mismatched id {} in the catalog",
                      row.name,
                      row.id);
            return rejectSnapshot();
        }
        auto chronicle = std::make_unique<Chronicle>();
        chronicle->setName(row.name);
        chronicle->setCid(row.id);
        if(!chronicleMap_->emplace(row.id, chronicle.get()).second)
        {
            LOG_ERROR("[ChronicleMetaDirectory] Duplicate ChronicleName={} with id {} in the catalog",
                      row.name,
                      row.id);
            return rejectSnapshot();
        }
        chronicle.release(); // The directory owns the inserted chronicle.
    }
    for(auto const& row: snapshot.stories)
    {
        auto chronicleRecord = chronicleMap_->find(chl::catalogChronicleIdOf(row.chronicle));
        if(!chl::catalogIdsMatch(row) || chronicleRecord == chronicleMap_->end() ||
           chronicleRecord->second->addStory(row.story).first != chronolog::CL_SUCCESS)
        {
            LOG_ERROR("[ChronicleMetaDirectory] Cannot load StoryName={} of ChronicleName={} from the catalog",
                      row.story,
                      row.chronicle);
            return rejectSnapshot();
        }
    }
    LOG_DEBUG("[ChronicleMetaDirectory] Loaded {} chronicles and {} stories from the catalog",
              snapshot.chronicles.size(),
              snapshot.stories.size());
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

/**
 * Acquire a Story
 * @param client_id: ClientID to acquire the Story
 * @param chronicle_name: name of the Chronicle that the Story belongs to
 * @param story_name: name of the Story
 * @param story_id to populate with the story_id assigned to the story
 * @return chronolog::CL_SUCCESS if succeed to destroy the Story \n
 *         chronolog::CL_ERR_NOT_EXIST if the Chronicle does not exist \n
 *         chronolog::CL_ERR_UNKNOWN otherwise
 */
int ChronicleMetaDirectory::acquire_story(chl::ClientId const& client_id,
                                          const std::string& chronicle_name,
                                          const std::string& story_name,
                                          StoryId& story_id)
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

    /* All checks passed, manipulate metadata */
    story_id = pStory->getSid();

    /* Increment AcquisitionCount */
    pStory->incrementAcquisitionCount();
    /* Add this client to acquirerClientList of the Story */
    pStory->addAcquirerClient(client_id, clientRegistryManager_->get_client_info(client_id));
    /* Add this Story to acquiredStoryMap for this client */
    clientRegistryManager_->add_story_acquisition(client_id, story_id, pStory);
    return chronolog::CL_SUCCESS;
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
                                          StoryId expected_story_id)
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
            /* All checks passed and entry found, manipulate metadata */
            /* Decrement AcquisitionCount; the post-decrement value tells the caller
             * whether other clients still hold the story. The recording group must
             * only be told to stop when the last acquirer releases. */
            uint64_t remaining_acquirers = pStory->decrementAcquisitionCount();
            was_last_acquirer = (remaining_acquirers == 0);
            story_id = pStory->getSid();
            /* Remove this client from acquirerClientList of the Story */
            pStory->removeAcquirerClient(client_id);
            /* Remove this Story from acquiredStoryMap for this client */
            ret = clientRegistryManager_->remove_story_acquisition(client_id, sid);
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

int ChronicleMetaDirectory::release_all_acquired_stories(chl::ClientId const& client_id,
                                                         std::vector<StoryId>& released_with_no_acquirers_left)
{
    released_with_no_acquirers_left.clear();
    if(clientRegistryManager_ == nullptr)
    {
        return chronolog::CL_ERR_UNKNOWN;
    }

    // Snapshot under the ClientRegistryManager's mutex; release_story below
    // mutates acquiredStoryList_ via the manager and an unsynchronized walk
    // here would race with concurrent Acquire/Release on this client.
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

    for(auto& [sid, pStory]: snapshot)
    {
        if(pStory == nullptr)
        {
            continue;
        }

        uint64_t cid = pStory->getCid();
        std::string const story_name = pStory->getName();

        std::string chronicle_name;
        {
            std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
            auto chronicleRecord = chronicleMap_->find(cid);
            if(chronicleRecord == chronicleMap_->end())
            {
                continue;
            }
            chronicle_name = chronicleRecord->second->getName();
        }

        StoryId released_id{0};
        bool was_last_acquirer = false;
        int ret = release_story(client_id, chronicle_name, story_name, released_id, was_last_acquirer);
        if(ret == chronolog::CL_SUCCESS)
        {
            // Only report ids whose last acquirer was this client. If other
            // clients still hold the story, the recording group must keep going.
            if(was_last_acquirer)
            {
                released_with_no_acquirers_left.push_back(released_id);
            }
        }
        else
        {
            LOG_WARNING("[ChronicleMetaDirectory] Failed to auto-release StoryName={} for ClientID={}: rc={}",
                        story_name.c_str(),
                        client_id,
                        ret);
        }
    }

    return chronolog::CL_SUCCESS;
}

int ChronicleMetaDirectory::set_chronicle_destroy_pending(std::string const& chronicle_name, bool pending)
{
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    int stored = store_.setChronicleDestroyPending(chl::catalogChronicleIdOf(chronicle_name), pending);
    if(stored != chronolog::CL_SUCCESS)
    {
        LOG_ERROR("[ChronicleMetaDirectory] Cannot set destroy_pending={} on ChronicleName={} in the catalog: {}",
                  pending,
                  chronicle_name.c_str(),
                  stored);
        return chronolog::CL_ERR_UNKNOWN;
    }
    return chronolog::CL_SUCCESS;
}

int ChronicleMetaDirectory::set_story_destroy_pending(std::string const& chronicle_name,
                                                      std::string const& story_name,
                                                      bool pending)
{
    std::lock_guard<std::mutex> chronicleMapLock(g_chronicleMetaDirectoryMutex_);
    int stored = store_.setStoryDestroyPending(Chronicle::storyIdOf(chronicle_name, story_name), pending);
    if(stored != chronolog::CL_SUCCESS)
    {
        LOG_ERROR("[ChronicleMetaDirectory] Cannot set destroy_pending={} on StoryName={} in ChronicleName={} in the "
                  "catalog: {}",
                  pending,
                  story_name.c_str(),
                  chronicle_name.c_str(),
                  stored);
        return chronolog::CL_ERR_UNKNOWN;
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
