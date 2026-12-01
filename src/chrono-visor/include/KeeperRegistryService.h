#ifndef KEEPER_REGISTRY_SERVICE_H
#define KEEPER_REGISTRY_SERVICE_H

#include <iostream>
#include <sstream>

#include <thallium.hpp>
#include <private/RpcReply.h>
#include <thallium/serialization/stl/string.hpp>

#include "KeeperIdCard.h"
#include "KeeperRegistrationMsg.h"
#include "KeeperStatsMsg.h"
#include "GrapherIdCard.h"
#include "GrapherRegistrationMsg.h"
#include "GrapherStatsMsg.h"
#include "PlayerIdCard.h"
#include "PlayerRegistrationMsg.h"
#include "PlayerStatsMsg.h"
#include "chrono_monitor.h"
#include "KeeperRegistry.h"

namespace tl = thallium;

namespace chronolog
{

class KeeperRegistryService: public tl::provider<KeeperRegistryService>
{

private:
    friend struct KeeperRegistryTestAccess;
    std::shared_ptr<char> lifetimeToken_ = std::make_shared<char>();
    KeeperRegistry& theKeeperProcessRegistry;
    bool legacy_ = false;

    void register_keeper(tl::request const& request, chronolog::KeeperRegistrationMsg const& keeperMsg)
    {
        int return_code = 0;
        std::stringstream ss, s1;
        ss << keeperMsg.getKeeperIdCard();
        s1 << keeperMsg.getAdminServiceId();
        LOG_INFO("[RegistryService] New Keeper Registered: KeeperIdCard: {}, AdminServiceId: {}", ss.str(), s1.str());
        return_code = theKeeperProcessRegistry.registerKeeperProcess(keeperMsg);
        rpc::respond(request, return_code);
    }

    void unregister_keeper(tl::request const& request, chronolog::KeeperIdCard const& keeper_id_card)
    {
        int return_code = 0;
        std::stringstream ss;
        ss << keeper_id_card;
        LOG_INFO("[RegistryService] Keeper Unregistered: KeeperIdCard: {}", ss.str());
        return_code = theKeeperProcessRegistry.unregisterKeeperProcess(keeper_id_card);
        rpc::respond(request, return_code);
    }

    void handle_stats_msg(tl::request const& request, chronolog::KeeperStatsMsg const& keeper_stats_msg)
    {
        std::stringstream ss;
        ss << keeper_stats_msg.getKeeperIdCard();
        LOG_DEBUG("[RegistryService] Keeper Stats: KeeperIdCard: {}, ActiveStoryCount: {}",
                  ss.str(),
                  keeper_stats_msg.getActiveStoryCount());
        rpc::respond(request, theKeeperProcessRegistry.answerKeeperStats(keeper_stats_msg));
    }

    void register_grapher(tl::request const& request, chronolog::GrapherRegistrationMsg const& registrationMsg)
    {
        int return_code = 0;
        std::stringstream ss;
        ss << registrationMsg;
        LOG_INFO("[RegistryService] register_grapher: {}", ss.str());
        return_code = theKeeperProcessRegistry.registerGrapherProcess(registrationMsg);
        rpc::respond(request, return_code);
    }

    void unregister_grapher(tl::request const& request, chronolog::GrapherIdCard const& id_card)
    {
        int return_code = 0;
        return_code = theKeeperProcessRegistry.unregisterGrapherProcess(id_card);
        rpc::respond(request, return_code);
    }

    void handle_grapher_stats_msg(tl::request const& request, chronolog::GrapherStatsMsg const& stats_msg)
    {
        std::stringstream ss;
        ss << stats_msg.getGrapherIdCard();
        LOG_DEBUG("[RegistryService] Grapher Stats: GrapherIdCard: {}, ActiveStoryCount: {}",
                  ss.str(),
                  stats_msg.getActiveStoryCount());
        rpc::respond(request, theKeeperProcessRegistry.answerGrapherStats(stats_msg));
    }

    void register_player(tl::request const& request, chronolog::PlayerRegistrationMsg const& registrationMsg)
    {
        int return_code = 0;
        std::stringstream ss;
        ss << registrationMsg;
        LOG_INFO("[RegistryService] register_player: {}", chronolog::to_string(registrationMsg));
        return_code = theKeeperProcessRegistry.registerPlayerProcess(registrationMsg);
        rpc::respond(request, return_code);
    }

    void unregister_player(tl::request const& request, chronolog::PlayerIdCard const& id_card)
    {
        int return_code = 0;
        LOG_INFO("[RegistryService] unregister_player: {}", chronolog::to_string(id_card));
        return_code = theKeeperProcessRegistry.unregisterPlayerProcess(id_card);
        rpc::respond(request, return_code);
    }

    void handle_player_stats_msg(tl::request const& request, chronolog::PlayerStatsMsg const& stats_msg)
    {
        std::stringstream ss;
        ss << stats_msg.getPlayerIdCard();
        // LOG_DEBUG("[KeeperRegistryService] Player Stats: PlayerIdCard: {}", chrono::to_string(stats_msg));
        rpc::respond(request, theKeeperProcessRegistry.answerPlayerStats(stats_msg));
    }


    KeeperRegistryService(tl::engine& tl_engine, uint16_t service_provider_id, KeeperRegistry& keeperRegistry)
        : tl::provider<KeeperRegistryService>(tl_engine, service_provider_id)
        , theKeeperProcessRegistry(keeperRegistry)
    {}
    void registerProcedures()
    {
        define("register_keeper", &KeeperRegistryService::register_keeper);
        define("unregister_keeper", &KeeperRegistryService::unregister_keeper);
        define("handle_stats_msg", &KeeperRegistryService::handle_stats_msg);
        define("register_grapher", &KeeperRegistryService::register_grapher);
        define("unregister_grapher", &KeeperRegistryService::unregister_grapher);
        define("handle_grapher_stats_msg", &KeeperRegistryService::handle_grapher_stats_msg);
        define("register_player", &KeeperRegistryService::register_player);
        define("unregister_player", &KeeperRegistryService::unregister_player);
        define("handle_player_stats_msg", &KeeperRegistryService::handle_player_stats_msg);
    }

    KeeperRegistryService(KeeperRegistryService const&) = delete;

    KeeperRegistryService& operator=(KeeperRegistryService const&) = delete;


public:
    static KeeperRegistryService*
    CreateKeeperRegistryService(tl::engine& tl_engine, uint16_t service_provider_id, KeeperRegistry& keeperRegistry)
    {
        auto service = new KeeperRegistryService(tl_engine, service_provider_id, keeperRegistry);
        service->registerProcedures();
        service->legacy_ = true;
        tl_engine.push_finalize_callback(service, [service] { delete service; });
        return service;
    }

    static KeeperRegistryService* CreateOwned(tl::engine& engine,
                                              uint16_t provider,
                                              KeeperRegistry& registry,
                                              std::shared_ptr<KeeperRegistryService>& root)
    {
        if(root)
            throw std::logic_error("Registry provider already exists for this MID");
        root.reset(new KeeperRegistryService(engine, provider, registry));
        root->registerProcedures(); // Root partial provider before first admission.
        return root.get();
    }
    ~KeeperRegistryService()
    {
        if(legacy_)
            get_engine().pop_finalize_callback(this);
    }
};
} // namespace chronolog

#endif
