#ifndef CHRONOLOG_CHRONICLEMETADIRECTORY_H
#define CHRONOLOG_CHRONICLEMETADIRECTORY_H

#include <cstdint>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include "Chronicle.h"
#include "VisorCatalogStore.h"
#include "chronolog_types.h"

class ClientRegistryManager;

typedef uint64_t StoryId;

// The visor's chronicles and stories. Each change is committed to the catalog
// store first, under the directory's mutex, and applied to memory only after
// the store returns success; a failed commit returns CL_ERR_UNKNOWN and leaves
// the directory unchanged. Reads are served from memory.
class ChronicleMetaDirectory
{
public:
    explicit ChronicleMetaDirectory(chronolog::VisorCatalogStore& store);

    ~ChronicleMetaDirectory();

    void set_client_registry_manager(ClientRegistryManager* pClientRegistryManager)
    {
        clientRegistryManager_ = pClientRegistryManager;
    }

    std::unordered_map<uint64_t, Chronicle*>* getChronicleMap() { return chronicleMap_; }

    // Fills an empty directory from the catalog's rows, at startup, and
    // rebuilds the client registry from its clients and acquisitions: a
    // loaded client holds its stories again without a Connect.
    int load(chronolog::CatalogSnapshot const& snapshot);

    int create_chronicle(const std::string& name);

    int destroy_chronicle(const std::string& name);

    int destroy_story(std::string const& chronicle_name, const std::string& story_name);

    // Inspect destroy eligibility for a single story under the directory mutex.
    // Returns CL_ERR_NOT_EXIST if the chronicle or story doesn't exist;
    // CL_ERR_ACQUIRED if any acquirer other than requester_client_id holds it;
    // CL_SUCCESS otherwise. Sets caller_holds_it when the requester is the
    // sole acquirer (Visor must auto-release before destroying), and sets
    // story_id to the resolved id when available.
    int evaluate_story_destroy(std::string const& chronicle_name,
                               std::string const& story_name,
                               chronolog::ClientId const& requester_client_id,
                               StoryId& story_id,
                               bool& caller_holds_it);

    // Inspect destroy eligibility for every story in the chronicle. Returns
    // CL_ERR_NOT_EXIST if the chronicle doesn't exist; CL_ERR_ACQUIRED if any
    // story has an acquirer other than requester_client_id; CL_SUCCESS
    // otherwise. Populates stories_to_auto_release with (id, name) pairs for
    // stories the requester holds (and only the requester holds).
    int evaluate_chronicle_destroy(std::string const& chronicle_name,
                                   chronolog::ClientId const& requester_client_id,
                                   std::vector<std::pair<StoryId, std::string>>& stories_to_auto_release);

    bool has_story(std::string const& chronicle_name, std::string const& story_name);

    // The first step of an acquire: stores a new story's row and reports its
    // id. Adds no hold. CL_ERR_ACQUIRED when the client holds the story
    // already, CL_ERR_NOT_EXIST when the chronicle does not exist. Without
    // `create` a missing story is CL_ERR_NOT_EXIST too, and nothing is stored.
    int prepare_acquisition(chronolog::ClientId const& client_id,
                            const std::string& chronicle_name,
                            const std::string& story_name,
                            StoryId&,
                            bool create = true);

    // Commits the client's acquisition row, on the recording group the story
    // is started on, and then adds the hold. CL_ERR_UNKNOWN when the commit
    // failed, with nothing changed.
    int add_acquisition(chronolog::ClientId const& client_id,
                        const std::string& chronicle_name,
                        const std::string& story_name,
                        chronolog::RecordingGroupId group,
                        uint32_t lease_secs);

    // Commits the story's roster when it differs from the one stored, so an
    // acquire that answers with the stored roster writes nothing. The story
    // must be held. CL_ERR_UNKNOWN when the commit failed.
    int store_recording(chronolog::CatalogRecording const& recording);

    // Deletes the acquisition row, and with the last one the story's roster
    // and inserts its rows of `stops` in the same transaction, before the
    // hold is removed. CL_ERR_UNKNOWN when the delete failed, with the hold
    // kept.
    int release_story(chronolog::ClientId const& client_id,
                      const std::string& chronicle_name,
                      const std::string& story_name,
                      StoryId&,
                      bool& was_last_acquirer,
                      StoryId expected_story_id = 0,
                      std::vector<chronolog::CatalogPendingStop> const& stops = {});

    // Deletes the client's row and its acquisition rows in one transaction,
    // then releases every story the client holds. Returns the StoryIds of
    // stories whose last acquirer was this client, so the caller can notify
    // the recording groups to stop only those. CL_ERR_UNKNOWN when the delete
    // failed, with nothing released. The client registry entry stays for the
    // caller to remove.
    // The rows of `stops` for a story no client holds after it are inserted
    // in the same transaction.
    int disconnect_client(chronolog::ClientId const& client_id,
                          std::vector<StoryId>& released_with_no_acquirers_left,
                          std::vector<chronolog::CatalogPendingStop> const& stops = {});

    // Commits the destroy_pending flag of a story or chronicle row before its
    // destroy goes to the graphers, with a pending row for each group in
    // `unregistered`, and returns those rows:
    // for a chronicle, one per story and group. CL_SUCCESS, or CL_ERR_UNKNOWN
    // when the store failed or has no row.
    int destroy_story_pending(std::string const& chronicle_name,
                              std::string const& story_name,
                              std::vector<chronolog::RecordingGroupId> const& unregistered,
                              std::vector<chronolog::CatalogPendingDestroy>& rows);

    int destroy_chronicle_pending(std::string const& chronicle_name,
                                  std::vector<chronolog::RecordingGroupId> const& unregistered,
                                  std::vector<chronolog::CatalogPendingDestroy>& rows);

    // Every registered grapher confirmed. If rows remain, the flag moves to
    // Confirmed and the name stays until the last row goes. With no rows or
    // CL_ERR_NOT_EXIST, the caller removes the name. Other failures leave
    // the name in place.
    chronolog::CatalogDestroyConfirmation confirm_story_destroy(std::string const& chronicle_name,
                                                                std::string const& story_name);
    chronolog::CatalogDestroyConfirmation confirm_chronicle_destroy(std::string const& chronicle_name);

    // The chronicle's destroy is Confirmed with pending rows left: no story of
    // it is created, acquired or destroyed on its own until they are gone.
    bool chronicle_destroy_confirmed(std::string const& chronicle_name);

    // Deletes the pending row of `group` a grapher reported finished, and
    // removes from memory what the store deleted with it (the story, or the
    // chronicle and its stories). CL_SUCCESS, CL_ERR_NOT_EXIST for a row not
    // stored, or the store's failure with memory unchanged.
    int delete_pending_destroy(StoryId story_id, chronolog::RecordingGroupId group);

    int show_chronicles(std::vector<std::string>&);

    int show_stories(const std::string& chronicle_name, std::vector<std::string>&);

private:
    // Removes the client's hold on the story from memory; the caller holds
    // the directory mutex and has committed the row's delete.
    int release_hold_locked(Story* pStory, chronolog::ClientId const& client_id, bool& was_last_acquirer);

    std::unordered_map<uint64_t, Chronicle*>* chronicleMap_;
    std::mutex g_chronicleMetaDirectoryMutex_;
    chronolog::VisorCatalogStore& store_;
    ClientRegistryManager* clientRegistryManager_ = nullptr;
    // The recordings rows as committed, by story.
    std::map<StoryId, chronolog::CatalogRecording> storedRecordings_;
    // Chronicles whose destroy_pending flag is Confirmed, as committed.
    std::set<uint64_t> confirmedChronicles_;
};

#endif //CHRONOLOG_CHRONICLEMETADIRECTORY_H
