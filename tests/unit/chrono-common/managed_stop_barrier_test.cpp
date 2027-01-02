#include <gtest/gtest.h>
#include <private/ManagedStopBarrier.h>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <cstdlib>
#include <thread>
#include <unistd.h>
namespace
{
namespace rpc = chronolog::rpc;
using Json = std::shared_ptr<json_object>;
Json parse(std::string const& text) { return Json(json_tokener_parse(text.c_str()), json_object_put); }
Json load(std::string const& path)
{
    std::ifstream in(path);
    return parse(std::string(std::istreambuf_iterator<char>(in), {}));
}
std::string bytes(std::string const& path)
{
    std::ifstream in(path);
    return std::string(std::istreambuf_iterator<char>(in), {});
}
json_object* get(json_object* object, char const* key)
{
    json_object* value = nullptr;
    json_object_object_get_ex(object, key, &value);
    return value;
}
void string(json_object* object, char const* key, std::string const& value)
{
    json_object_object_add(object, key, json_object_new_string(value.c_str()));
}
void integer(json_object* object, char const* key, int64_t value)
{
    json_object_object_add(object, key, json_object_new_int64(value));
}
void write(std::string const& path, json_object* object)
{
    std::ofstream(path) << json_object_to_json_string_ext(object, JSON_C_TO_STRING_PLAIN);
}
class ManagedBarrier: public testing::Test
{
protected:
    std::filesystem::path work;
    std::string keeper, grapher, endpoint = "ofi+sockets://127.0.0.1:7001@1", previous, previousRoot;
    bool hadPrevious = false, hadRoot = false;
    Json keeperRecord, grapherRecord, manifest;
    rpc::NativeRetirementSnapshot native;
    void SetUp() override
    {
        if(auto old = std::getenv("CHRONOLOG_DEPLOYMENT_ID"))
        {
            hadPrevious = true;
            previous = old;
        }
        if(auto root = std::getenv("CHRONOLOG_DEPLOYMENT_ROOT"))
        {
            hadRoot = true;
            previousRoot = root;
        }
        unsetenv("CHRONOLOG_DEPLOYMENT_ROOT");
        setenv("CHRONOLOG_DEPLOYMENT_ID", "unit-managed-deployment", 1);
        char pattern[] = "/tmp/chronolog-barrier-XXXXXX";
        work = mkdtemp(pattern);
        std::filesystem::create_directories(work / "conf");
        std::filesystem::create_directories(work / "monitor/lifecycle");
        keeper = (work / "conf/keeper.json").string();
        grapher = (work / "conf/grapher.json").string();
        std::ofstream(keeper)
                << R"({"chrono_keeper":{"RecordingGroup":1,"KeeperDataStoreAdminService":{"rpc":{"protocol_conf":"ofi+sockets","service_ip":"127.0.0.1","service_base_port":7001,"service_provider_id":1}}}})";
        std::ofstream(grapher) << R"({"chrono_grapher":{"RecordingGroup":1}})";
        // Pure file-provenance fixture: this synthetic snapshot is not native
        // initialization, physical release, or daemon lifecycle evidence.
        native.generation = 7;
        keeperRecord = record(keeper, "keeper");
        grapherRecord = record(grapher, "grapher");
        manifest = parse(
                R"({"id":"unit-managed-deployment","state":"stopping","stop_attempt":"stable-stop","records":[]})");
        auto roster = get(manifest.get(), "records");
        json_object_array_add(roster, json_object_get(keeperRecord.get()));
        json_object_array_add(roster, json_object_get(grapherRecord.get()));
        write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
    }
    void TearDown() override
    {
        if(hadPrevious)
            setenv("CHRONOLOG_DEPLOYMENT_ID", previous.c_str(), 1);
        else
            unsetenv("CHRONOLOG_DEPLOYMENT_ID");
        if(hadRoot)
            setenv("CHRONOLOG_DEPLOYMENT_ROOT", previousRoot.c_str(), 1);
        else
            unsetenv("CHRONOLOG_DEPLOYMENT_ROOT");
        std::filesystem::remove_all(work);
    }
    Json record(std::string const& config, char const* role)
    {
        rpc::LifecycleStatus status(config);
        EXPECT_TRUE(status.publish(rpc::ShutdownState::Quiescing, -27, 1, rpc::RpcDeadline::Clock::now(), &native));
        auto result = load(config + ".lifecycle.json");
        string(result.get(), "component", role);
        string(result.get(), "config_bytes", bytes(config));
        return result;
    }
    bool ready()
    {
        return rpc::ManagedStopBarrier::PublishReady(keeper, 1, 7, endpoint, {true, true, true, true, true});
    }
    Json packet()
    {
        auto result = parse(
                R"({"deployment_id":"unit-managed-deployment","stop_attempt":"stable-stop","recipient_native_generation":7,"keepers":[]})");
        json_object_object_add(result.get(), "recipient", json_object_get(grapherRecord.get()));
        string(result.get(), "recipient_config_bytes", bytes(grapher));
        auto item = parse("{}");
        json_object_object_add(item.get(), "record", json_object_get(keeperRecord.get()));
        string(item.get(), "ready_bytes", bytes(keeper + ".ready.json"));
        string(item.get(), "target", endpoint);
        integer(item.get(), "group", 1);
        json_object_array_add(get(result.get(), "keepers"), json_object_get(item.get()));
        return result;
    }
    void permit()
    {
        auto value =
                parse(R"({"deployment_id":"unit-managed-deployment","stop_attempt":"stable-stop","publishers":[]})");
        json_object_object_add(value.get(), "recipient", json_object_get(keeperRecord.get()));
        string(value.get(), "recipient_config_bytes", bytes(keeper));
        string(value.get(), "ready_bytes", bytes(keeper + ".ready.json"));
        auto publisher = parse("{}");
        json_object_object_add(publisher.get(), "record", json_object_get(grapherRecord.get()));
        string(publisher.get(), "ack_path", grapher + ".park-ack.json");
        string(publisher.get(), "ack_bytes", bytes(grapher + ".park-ack.json"));
        json_object_array_add(get(value.get(), "publishers"), json_object_get(publisher.get()));
        write(keeper + ".retirement-permit.json", value.get());
    }
};
// A keeper that takes an unreadable deployment record for "no managed stop"
// would leave without its permit.
TEST_F(ManagedBarrier, AnUnreadableDeploymentRecordIsNotTakenForNoManagedStop)
{
    auto const path = (work / "monitor/lifecycle/deployment.json").string();
    auto asked = [&] { return rpc::ManagedStopBarrier::StopRequested(keeper); };
    EXPECT_EQ(std::optional<bool>(true), asked());
    string(manifest.get(), "state", "running");
    write(path, manifest.get());
    EXPECT_EQ(std::optional<bool>(false), asked());
    string(manifest.get(), "state", "stopping");
    string(manifest.get(), "id", "another-deployment");
    write(path, manifest.get());
    EXPECT_EQ(std::optional<bool>(false), asked());
    std::ofstream(path, std::ios::trunc) << R"({"id":"unit-managed-deployment","sta)";
    EXPECT_EQ(std::nullopt, asked());
    std::filesystem::permissions(path, std::filesystem::perms::none);
    EXPECT_EQ(std::nullopt, asked());
    // The controller writes the record before it signals a daemon, so without
    // a record there is no managed stop.
    std::filesystem::remove(path);
    EXPECT_EQ(std::optional<bool>(false), asked());
    // The configuration only leads to the record. If it is away for a moment,
    // nothing is known about the record.
    string(manifest.get(), "id", "unit-managed-deployment");
    write(path, manifest.get());
    std::filesystem::rename(keeper, keeper + ".away");
    EXPECT_EQ(std::nullopt, asked());
    // A managed launch names the directory, and the configuration does not matter.
    setenv("CHRONOLOG_DEPLOYMENT_ROOT", work.c_str(), 1);
    EXPECT_EQ(std::optional<bool>(true), asked());
    std::filesystem::remove(path);
    EXPECT_EQ(std::optional<bool>(false), asked());
    // Not launched by a controller: nothing to read, and nothing to wait for.
    unsetenv("CHRONOLOG_DEPLOYMENT_ID");
    EXPECT_EQ(std::optional<bool>(false), asked());
}

// The evidence counts only while a controller holds the deployment lock. Every
// daemon looks at that lock in each round of its stop, so the look of another
// daemon must not count as a controller.
TEST_F(ManagedBarrier, AnotherDaemonsLookAtTheLockIsNotTakenForAController)
{
    json_object_object_add(manifest.get(), "keepers", json_object_new_array());
    auto const path = (work / "monitor/lifecycle/deployment.json").string();
    write(path, manifest.get());
    auto evidence = parse(
            R"({"deployment_id":"unit-managed-deployment","stop_attempt":"stable-stop","recipient_attempt":1,"group":1,"keepers":[]})");
    string(evidence.get(), "managed_fence_bytes", bytes(path));
    string(evidence.get(), "recipient_config_bytes", bytes(grapher));
    json_object_object_add(evidence.get(), "recipient", json_object_get(grapherRecord.get()));
    write(grapher + ".stop-evidence.json", evidence.get());
    int held = open((work / "monitor/lifecycle/control.lock").c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0600);
    ASSERT_GE(held, 0);
    auto look = [&] { return rpc::StopDependencyEvidence::Load(grapher, 1, 1); };
    ASSERT_EQ(flock(held, LOCK_EX | LOCK_NB), 0);
    EXPECT_TRUE(look().valid()) << look().reason();
    ASSERT_EQ(flock(held, LOCK_SH | LOCK_NB), 0);
    EXPECT_EQ("No active managed stop fence", look().reason());
    close(held);
    EXPECT_EQ("No active managed stop fence", look().reason());
    std::atomic<unsigned> taken{0};
    auto rounds = [&]
    {
        for(int i = 0; i != 1000; ++i) taken += look().valid();
    };
    std::thread other(rounds);
    rounds();
    other.join();
    EXPECT_EQ(0u, taken.load());
}

TEST_F(ManagedBarrier, EveryDataGateMustCompleteBeforeAnImmutableReadyRecordExists)
{
    for(unsigned missing = 0; missing != 5; ++missing)
    {
        bool gates[5] = {true, true, true, true, true};
        gates[missing] = false;
        EXPECT_FALSE(rpc::ManagedStopBarrier::PublishReady(keeper,
                                                           1,
                                                           7,
                                                           endpoint,
                                                           {gates[0], gates[1], gates[2], gates[3], gates[4]}));
        EXPECT_FALSE(std::filesystem::exists(keeper + ".ready.json"));
    }
    ASSERT_TRUE(ready());
    auto original = bytes(keeper + ".ready.json");
    rpc::LifecycleStatus status(keeper);
    ASSERT_TRUE(status.publish(rpc::ShutdownState::Draining, -27, 2, rpc::RpcDeadline::Clock::now(), &native));
    EXPECT_TRUE(ready());
    EXPECT_EQ(bytes(keeper + ".ready.json"), original);
}
TEST_F(ManagedBarrier, ExactReadyAndNativeCleanupAcksPermitTheSameDrainAcrossCallerAttempts)
{
    ASSERT_TRUE(ready());
    auto request = packet();
    write(grapher + ".publisher-park.json", request.get());
    auto proof = rpc::ManagedStopBarrier::LoadPublisher(grapher, 1, 7);
    ASSERT_TRUE(proof.valid()) << proof.reason();
    ASSERT_EQ(proof.requests().size(), 1u);
    EXPECT_FALSE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    ASSERT_TRUE(proof.acknowledge(proof.requests()));
    permit();
    EXPECT_TRUE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    rpc::LifecycleStatus status(keeper);
    ASSERT_TRUE(status.publish(rpc::ShutdownState::Draining, -27, 9, rpc::RpcDeadline::Clock::now(), &native));
    EXPECT_TRUE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    EXPECT_FALSE(rpc::ManagedStopBarrier::Permit(keeper, 1, 8));
}
TEST_F(ManagedBarrier, ChangedRecipientReadyConfigBootOrStopIdentityCannotPark)
{
    ASSERT_TRUE(ready());
    auto original = packet();
    for(auto field: {"stop_attempt", "recipient_config_bytes"})
    {
        auto value = parse(json_object_to_json_string(original.get()));
        string(value.get(), field, "wrong");
        write(grapher + ".publisher-park.json", value.get());
        EXPECT_FALSE(rpc::ManagedStopBarrier::LoadPublisher(grapher, 1, 7).valid());
    }
    auto value = parse(json_object_to_json_string(original.get()));
    integer(value.get(), "recipient_native_generation", 8);
    write(grapher + ".publisher-park.json", value.get());
    EXPECT_FALSE(rpc::ManagedStopBarrier::LoadPublisher(grapher, 1, 7).valid());
    value = parse(json_object_to_json_string(original.get()));
    string(get(value.get(), "recipient"), "boot_id", "restarted");
    write(grapher + ".publisher-park.json", value.get());
    EXPECT_FALSE(rpc::ManagedStopBarrier::LoadPublisher(grapher, 1, 7).valid());
    write(grapher + ".publisher-park.json", original.get());
    std::ofstream(keeper + ".ready.json", std::ios::app) << " ";
    EXPECT_FALSE(rpc::ManagedStopBarrier::LoadPublisher(grapher, 1, 7).valid());
}
TEST_F(ManagedBarrier, MissingNativeCleanupAckRestartOrIncompletePublisherRosterCannotPermit)
{
    ASSERT_TRUE(ready());
    auto request = packet();
    write(grapher + ".publisher-park.json", request.get());
    auto proof = rpc::ManagedStopBarrier::LoadPublisher(grapher, 1, 7);
    ASSERT_TRUE(proof.valid());
    ASSERT_TRUE(proof.acknowledge({}));
    permit();
    EXPECT_FALSE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    ASSERT_TRUE(proof.acknowledge(proof.requests()));
    permit();
    ASSERT_TRUE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    auto status = load(grapher + ".lifecycle.json");
    string(status.get(), "start_ticks", "new-start");
    write(grapher + ".lifecycle.json", status.get());
    EXPECT_FALSE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    write(grapher + ".lifecycle.json", grapherRecord.get());
    auto missing = parse(json_object_to_json_string(grapherRecord.get()));
    string(missing.get(), "config", grapher + "-another");
    json_object_array_add(get(manifest.get(), "records"), json_object_get(missing.get()));
    write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
    EXPECT_FALSE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
}
TEST_F(ManagedBarrier, VisorPublicProofIsEarlyStableAndDoesNotGrantFinalRetirement)
{
    auto visor = (work / "conf/visor.json").string();
    std::ofstream(visor)
            << R"({"chrono_visor":{"VisorKeeperRegistryService":{"rpc":{"protocol_conf":"ofi+sockets","service_ip":"127.0.0.1","service_base_port":8888,"service_provider_id":88}}}})";
    native.initializedMids = 3;
    auto visorRecord = record(visor, "visor");
    json_object_array_add(get(manifest.get(), "records"), json_object_get(visorRecord.get()));
    write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
    auto endpoint = "ofi+sockets://127.0.0.1:8888@88";
    EXPECT_FALSE(rpc::ManagedStopBarrier::PublishPublicQuiesced(visor, 7, endpoint, {true, false, true}));
    EXPECT_FALSE(std::filesystem::exists(visor + ".public-quiesced.json"));
    native.initializedMids = 2;
    record(visor, "visor");
    EXPECT_FALSE(rpc::ManagedStopBarrier::PublishPublicQuiesced(visor, 7, endpoint, {true, true, true}));
    native.initializedMids = 3;
    record(visor, "visor");
    ASSERT_TRUE(rpc::ManagedStopBarrier::PublishPublicQuiesced(visor, 7, endpoint, {true, true, true}));
    // Both peers are still Quiescing and no terminal permit exists. This early
    // proof must never wait for them or stand in for physical retirement.
    EXPECT_FALSE(rpc::ManagedStopBarrier::PermitVisorRetirement(visor, 7));
    auto original = bytes(visor + ".public-quiesced.json");
    rpc::LifecycleStatus status(visor);
    ASSERT_TRUE(status.publish(rpc::ShutdownState::Draining, -27, 8, rpc::RpcDeadline::Clock::now(), &native));
    EXPECT_TRUE(rpc::ManagedStopBarrier::PublishPublicQuiesced(visor, 7, endpoint, {true, true, true}));
    EXPECT_EQ(bytes(visor + ".public-quiesced.json"), original);
    EXPECT_FALSE(rpc::ManagedStopBarrier::PermitVisorRetirement(visor, 8));
}
TEST_F(ManagedBarrier, KeeperPermitRequiresEveryManagedVisorToCloseFutureDispatch)
{
    auto visor = (work / "conf/visor.json").string();
    std::ofstream(visor)
            << R"({"chrono_visor":{"VisorKeeperRegistryService":{"rpc":{"protocol_conf":"ofi+sockets","service_ip":"127.0.0.1","service_base_port":8888,"service_provider_id":88}}}})";
    native.initializedMids = 3;
    auto visorRecord = record(visor, "visor");
    json_object_array_add(get(manifest.get(), "records"), json_object_get(visorRecord.get()));
    write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
    ASSERT_TRUE(ready());
    auto request = packet();
    write(grapher + ".publisher-park.json", request.get());
    auto proof = rpc::ManagedStopBarrier::LoadPublisher(grapher, 1, 7);
    ASSERT_TRUE(proof.valid()) << proof.reason();
    ASSERT_TRUE(proof.acknowledge(proof.requests()));
    permit();
    EXPECT_FALSE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    ASSERT_TRUE(rpc::ManagedStopBarrier::PublishPublicQuiesced(visor,
                                                               7,
                                                               "ofi+sockets://127.0.0.1:8888@88",
                                                               {true, true, true}));
    auto value = load(keeper + ".retirement-permit.json");
    auto visors = json_object_new_array();
    auto item = parse("{}");
    json_object_object_add(item.get(), "record", json_object_get(visorRecord.get()));
    string(item.get(), "proof_path", visor + ".public-quiesced.json");
    string(item.get(), "proof_bytes", bytes(visor + ".public-quiesced.json"));
    json_object_array_add(visors, json_object_get(item.get()));
    json_object_object_add(value.get(), "visors", visors);
    write(keeper + ".retirement-permit.json", value.get());
    EXPECT_TRUE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    auto changed = load(visor + ".public-quiesced.json");
    json_object_object_add(changed.get(), "keeper_dispatch_closed", json_object_new_boolean(false));
    write(visor + ".public-quiesced.json", changed.get());
    EXPECT_FALSE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
}
} // namespace

TEST_F(ManagedBarrier, ExplicitDeploymentRootBindsConfiguredPathsOutsideTheDefaultConfDirectory)
{
    auto configuration = bytes(keeper);
    auto directory = work / "separate-config" / "nested";
    std::filesystem::create_directories(directory);
    keeper = (directory / "keeper.json").string();
    std::ofstream(keeper) << configuration;
    keeperRecord = record(keeper, "keeper");
    json_object_array_put_idx(get(manifest.get(), "records"), 0, json_object_get(keeperRecord.get()));
    write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
    EXPECT_FALSE(ready());
    setenv("CHRONOLOG_DEPLOYMENT_ROOT", work.c_str(), 1);
    ASSERT_TRUE(ready());
    auto request = packet();
    write(grapher + ".publisher-park.json", request.get());
    auto proof = rpc::ManagedStopBarrier::LoadPublisher(grapher, 1, 7);
    ASSERT_TRUE(proof.valid()) << proof.reason();
    ASSERT_TRUE(proof.acknowledge(proof.requests()));
    permit();
    EXPECT_TRUE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    auto wrongRoot = work / "unrelated";
    setenv("CHRONOLOG_DEPLOYMENT_ROOT", wrongRoot.c_str(), 1);
    EXPECT_FALSE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
}

TEST_F(ManagedBarrier, EveryPlayerQueryProofRetainsFourMidsAndBindsTheSameKeeperDrain)
{
    auto player = (work / "conf/player.json").string();
    std::ofstream(player)
            << R"({"chrono_player":{"RecordingGroup":1,"PlaybackQueryService":{"rpc":{"protocol_conf":"ofi+sockets","service_ip":"127.0.0.1","service_base_port":7003,"service_provider_id":3}}}})";
    native.initializedMids = 4;
    auto playerRecord = record(player, "player");
    json_object_array_add(get(manifest.get(), "records"), json_object_get(playerRecord.get()));
    write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
    auto request = parse(
            R"({"deployment_id":"unit-managed-deployment","stop_attempt":"stable-stop","recipient_native_generation":7})");
    json_object_object_add(request.get(), "recipient", json_object_get(playerRecord.get()));
    string(request.get(), "recipient_config_bytes", bytes(player));
    write(player + ".queries-quiesce.json", request.get());
    ASSERT_TRUE(rpc::ManagedStopBarrier::QueriesRequested(player, 1, 7));
    auto endpoint = "ofi+sockets://127.0.0.1:7003@3";
    EXPECT_FALSE(rpc::ManagedStopBarrier::PublishQueriesQuiesced(player, 1, 7, endpoint, {true, false, true}));
    ASSERT_TRUE(rpc::ManagedStopBarrier::PublishQueriesQuiesced(player, 1, 7, endpoint, {true, true, true}));
    auto original = bytes(player + ".queries-quiesced.json");
    ASSERT_TRUE(ready());
    auto batch = packet();
    write(grapher + ".publisher-park.json", batch.get());
    auto publisher = rpc::ManagedStopBarrier::LoadPublisher(grapher, 1, 7);
    ASSERT_TRUE(publisher.valid());
    ASSERT_TRUE(publisher.acknowledge(publisher.requests()));
    permit();
    EXPECT_FALSE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    auto value = load(keeper + ".retirement-permit.json");
    auto players = json_object_new_array();
    auto item = parse("{}");
    json_object_object_add(item.get(), "record", json_object_get(playerRecord.get()));
    string(item.get(), "proof_path", player + ".queries-quiesced.json");
    string(item.get(), "proof_bytes", original);
    json_object_array_add(players, json_object_get(item.get()));
    json_object_object_add(value.get(), "players", players);
    write(keeper + ".retirement-permit.json", value.get());
    EXPECT_TRUE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    rpc::LifecycleStatus playerStatus(player);
    ASSERT_TRUE(playerStatus.publish(rpc::ShutdownState::Draining, -27, 8, rpc::RpcDeadline::Clock::now(), &native));
    EXPECT_TRUE(rpc::ManagedStopBarrier::PublishQueriesQuiesced(player, 1, 7, endpoint, {true, true, true}));
    EXPECT_EQ(original, bytes(player + ".queries-quiesced.json"));
    EXPECT_TRUE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    native.finalizedMids = 1;
    ASSERT_TRUE(playerStatus.publish(rpc::ShutdownState::Draining, -27, 9, rpc::RpcDeadline::Clock::now(), &native));
    EXPECT_FALSE(rpc::ManagedStopBarrier::Permit(keeper, 1, 7));
    native.finalizedMids = 0;
    ASSERT_TRUE(playerStatus.publish(rpc::ShutdownState::Draining, -27, 10, rpc::RpcDeadline::Clock::now(), &native));
    string(request.get(), "stop_attempt", "different-drain");
    write(player + ".queries-quiesce.json", request.get());
    EXPECT_FALSE(rpc::ManagedStopBarrier::QueriesRequested(player, 1, 7));
}
TEST_F(ManagedBarrier, EmptyKeeperPartialPlayerNeedsCompleteHostInventoryAndClosedStartFence)
{
    auto player = (work / "conf/partial-player.json").string();
    std::ofstream(player) << R"({"chrono_player":{"RecordingGroup":1}})";
    native.initializedMids = 1; // Synthetic file eligibility, NOT native cleanup proof.
    auto playerRecord = record(player, "player");
    auto roster = json_object_new_array();
    json_object_array_add(roster, json_object_get(playerRecord.get()));
    json_object_object_add(manifest.get(), "records", roster);
    json_object_object_add(manifest.get(), "keepers", json_object_new_array());
    auto hosts = json_object_new_array();
    json_object_array_add(hosts, json_object_new_string("local"));
    json_object_object_add(manifest.get(), "hosts", hosts);
    json_object_object_add(manifest.get(), "stop_inventory_routes", json_object_get(hosts));
    for(auto flag: {"inventory_complete", "stop_inventory_complete", "keeper_launches_closed"})
        json_object_object_add(manifest.get(), flag, json_object_new_boolean(true));
    write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
    auto packet = parse(
            R"({"deployment_id":"unit-managed-deployment","stop_attempt":"stable-stop","recipient_native_generation":7,"services":[],"empty_keeper_roster":true,"keeper_launches_closed":true})");
    json_object_object_add(packet.get(), "recipient", json_object_get(playerRecord.get()));
    string(packet.get(), "recipient_config_bytes", bytes(player));
    write(player + ".ingestion-stop-permit.json", packet.get());
    auto lockPath = work / "monitor/lifecycle/control.lock";
    int held = open(lockPath.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0600);
    ASSERT_GE(held, 0);
    struct Close
    {
        int fd;
        ~Close() { close(fd); }
    } closeLock{held};
    ASSERT_EQ(flock(held, LOCK_EX | LOCK_NB), 0);
    EXPECT_TRUE(rpc::ManagedStopBarrier::PermitPlayerIngestionStop(player, 1, 7));
    EXPECT_FALSE(std::filesystem::exists(player + ".queries-quiesced.json"));
    json_object_object_add(manifest.get(), "pending_launch", json_object_new_object());
    write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
    EXPECT_FALSE(rpc::ManagedStopBarrier::PermitPlayerIngestionStop(player, 1, 7));
    json_object_object_del(manifest.get(), "pending_launch");
    json_object_object_add(manifest.get(), "stop_inventory_complete", json_object_new_boolean(false));
    write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
    EXPECT_FALSE(rpc::ManagedStopBarrier::PermitPlayerIngestionStop(player, 1, 7));
    json_object_object_add(manifest.get(), "stop_inventory_complete", json_object_new_boolean(true));
    write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
    ASSERT_EQ(flock(held, LOCK_UN), 0);
    EXPECT_FALSE(rpc::ManagedStopBarrier::PermitPlayerIngestionStop(player, 1, 7));
    // Another daemon that looks at the lock is not a controller.
    ASSERT_EQ(flock(held, LOCK_SH | LOCK_NB), 0);
    EXPECT_FALSE(rpc::ManagedStopBarrier::PermitPlayerIngestionStop(player, 1, 7));
}

class PartialPlayerTerminal: public ManagedBarrier
{
protected:
    std::string player, visor, drain;
    Json playerRecord, visorRecord, terminalValue, ingestion, finalPacket, terminalItem;
    int held = -1;
    void saveTerminal()
    {
        write(player + ".lifecycle.json", terminalValue.get());
        string(terminalItem.get(), "terminal_bytes", bytes(player + ".lifecycle.json"));
        write(visor + ".retirement-permit.json", finalPacket.get());
    }
    void SetUp() override
    {
        ManagedBarrier::SetUp();
        player = (work / "conf/partial-player.json").string();
        visor = (work / "conf/visor.json").string();
        std::ofstream(player) << R"({"chrono_player":{"RecordingGroup":1}})";
        std::ofstream(visor)
                << R"({"chrono_visor":{"VisorKeeperRegistryService":{"rpc":{"protocol_conf":"ofi+sockets","service_ip":"127.0.0.1","service_base_port":8888,"service_provider_id":88}}}})";
        // These counters exercise file validation only, not native retirement.
        native.initializedMids = native.finalizedMids = native.finalizeCalls = native.finalizeReturns = 2;
        native.constructorUnitsCreated = native.constructorUnitsRetired = native.poolsCreated = native.poolsRetired = 2;
        native.rpcStreamsCreated = native.rpcStreamsRetired = 2;
        native.primaryReleases = 1;
        native.streamsBeforeRelease = 1;
        native.complete = native.abtUninitialized = native.samePrimary = true;
        playerRecord = record(player, "player");
        rpc::LifecycleStatus status(player);
        ASSERT_TRUE(status.publish(rpc::ShutdownState::Stopped,
                                   0,
                                   2,
                                   rpc::RpcDeadline::Clock::now(),
                                   &native,
                                   0,
                                   rpc::LifecycleStatus::Startup{false, true}));
        terminalValue = load(player + ".lifecycle.json");
        drain = "drain:" + std::string(json_object_get_string(get(playerRecord.get(), "boot_id"))) + ":" +
                std::to_string(getpid()) + ":" + json_object_get_string(get(playerRecord.get(), "start_ticks")) + ":7";
        ASSERT_EQ(std::string(json_object_get_string(get(terminalValue.get(), "drain_id"))), drain);
        native = {};
        native.generation = 7;
        native.initializedMids = 3;
        visorRecord = record(visor, "visor");
        auto roster = json_object_new_array();
        json_object_array_add(roster, json_object_get(playerRecord.get()));
        json_object_array_add(roster, json_object_get(visorRecord.get()));
        json_object_object_add(manifest.get(), "records", roster);
        json_object_object_add(manifest.get(), "keepers", json_object_new_array());
        auto hosts = parse(R"(["local"])");
        json_object_object_add(manifest.get(), "hosts", json_object_get(hosts.get()));
        json_object_object_add(manifest.get(), "stop_inventory_routes", json_object_get(hosts.get()));
        for(auto flag: {"inventory_complete", "stop_inventory_complete", "keeper_launches_closed"})
            json_object_object_add(manifest.get(), flag, json_object_new_boolean(true));
        write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
        ingestion = parse(
                R"({"deployment_id":"unit-managed-deployment","stop_attempt":"stable-stop","recipient_native_generation":7,"services":[],"empty_keeper_roster":true,"keeper_launches_closed":true})");
        json_object_object_add(ingestion.get(), "recipient", json_object_get(playerRecord.get()));
        string(ingestion.get(), "recipient_config_bytes", bytes(player));
        string(ingestion.get(), "recipient_drain_id", drain);
        write(player + ".ingestion-stop-permit.json", ingestion.get());
        ASSERT_TRUE(rpc::ManagedStopBarrier::PublishPublicQuiesced(visor,
                                                                   7,
                                                                   "ofi+sockets://127.0.0.1:8888@88",
                                                                   {true, true, true}));
        terminalItem = parse(R"({"authoritative_absent":true,"failed_start":{}})");
        json_object_object_add(terminalItem.get(), "record", json_object_get(playerRecord.get()));
        string(terminalItem.get(), "config_bytes", bytes(player));
        auto digest = std::string(64, 'a');
        string(playerRecord.get(), "terminal_sha256", digest);
        auto retained = (work / "monitor/lifecycle/player-retained.json").string();
        write(retained, playerRecord.get());
        string(terminalItem.get(), "record_path", retained);
        string(terminalItem.get(), "record_bytes", bytes(retained));
        string(terminalItem.get(), "terminal_sha256", digest);
        string(get(terminalItem.get(), "failed_start"), "permit_path", player + ".ingestion-stop-permit.json");
        string(get(terminalItem.get(), "failed_start"), "permit_bytes", bytes(player + ".ingestion-stop-permit.json"));
        finalPacket = parse(
                R"({"deployment_id":"unit-managed-deployment","stop_attempt":"stable-stop","recipient_native_generation":7,"services":[]})");
        json_object_object_add(finalPacket.get(), "recipient", json_object_get(visorRecord.get()));
        string(finalPacket.get(), "recipient_config_bytes", bytes(visor));
        string(finalPacket.get(), "public_quiesced_bytes", bytes(visor + ".public-quiesced.json"));
        json_object_array_add(get(finalPacket.get(), "services"), json_object_get(terminalItem.get()));
        saveTerminal();
        held = open((work / "monitor/lifecycle/control.lock").c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0600);
        ASSERT_GE(held, 0);
        ASSERT_EQ(flock(held, LOCK_EX | LOCK_NB), 0);
    }
    void TearDown() override
    {
        if(held >= 0)
            close(held);
        ManagedBarrier::TearDown();
    }
};
TEST_F(PartialPlayerTerminal, ExactInterruptedTwoMidTerminalPermitsFinalVisorCleanup)
{
    EXPECT_TRUE(rpc::ManagedStopBarrier::PermitVisorRetirement(visor, 7));
}
TEST_F(PartialPlayerTerminal, MarkerUnknownCleanupStalePermitAndOpenStartRemainIncomplete)
{
    ASSERT_TRUE(rpc::ManagedStopBarrier::PermitVisorRetirement(visor, 7));
    for(auto field: {"startup_succeeded", "startup_interrupted"})
    {
        json_object_object_add(terminalValue.get(),
                               field,
                               json_object_new_boolean(std::string(field) == "startup_succeeded"));
        saveTerminal();
        EXPECT_FALSE(rpc::ManagedStopBarrier::PermitVisorRetirement(visor, 7));
        json_object_object_add(terminalValue.get(),
                               field,
                               json_object_new_boolean(std::string(field) != "startup_succeeded"));
    }
    auto proof = get(terminalValue.get(), "native_proof");
    integer(proof, "constructor_units_retired", 1);
    saveTerminal();
    EXPECT_FALSE(rpc::ManagedStopBarrier::PermitVisorRetirement(visor, 7));
    integer(proof, "constructor_units_retired", 2);
    saveTerminal();
    for(auto field: {"recipient_drain_id", "stop_attempt", "recipient_config_bytes"})
    {
        auto original = bytes(player + ".ingestion-stop-permit.json");
        auto altered = parse(original);
        string(altered.get(), field, "wrong");
        write(player + ".ingestion-stop-permit.json", altered.get());
        string(get(terminalItem.get(), "failed_start"), "permit_bytes", bytes(player + ".ingestion-stop-permit.json"));
        saveTerminal();
        EXPECT_FALSE(rpc::ManagedStopBarrier::PermitVisorRetirement(visor, 7));
        std::ofstream(player + ".ingestion-stop-permit.json") << original;
        string(get(terminalItem.get(), "failed_start"), "permit_bytes", original);
    }
    saveTerminal();
    std::ofstream(player + ".ingestion-stop-permit.json", std::ios::app) << ' ';
    EXPECT_FALSE(rpc::ManagedStopBarrier::PermitVisorRetirement(visor, 7));
    write(player + ".ingestion-stop-permit.json", ingestion.get());
    json_object_object_add(manifest.get(), "pending_launch", nullptr);
    write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
    EXPECT_FALSE(rpc::ManagedStopBarrier::PermitVisorRetirement(visor, 7));
    json_object_object_del(manifest.get(), "pending_launch");
    write((work / "monitor/lifecycle/deployment.json").string(), manifest.get());
    ASSERT_EQ(flock(held, LOCK_UN), 0);
    EXPECT_FALSE(rpc::ManagedStopBarrier::PermitVisorRetirement(visor, 7));
}

TEST_F(PartialPlayerTerminal, IngestionPermitAndNormalCodeMarkerUseTheSameStableDrain)
{
    ASSERT_TRUE(rpc::ManagedStopBarrier::PermitPlayerIngestionStop(player, 1, 7));
    rpc::LifecycleStatus status(player);
    ASSERT_TRUE(status.publish(rpc::ShutdownState::Draining,
                               -27,
                               9,
                               rpc::RpcDeadline::Clock::now(),
                               &native,
                               0,
                               rpc::LifecycleStatus::Startup{false, true}));
    auto later = load(player + ".lifecycle.json");
    EXPECT_EQ(std::string(json_object_get_string(get(later.get(), "drain_id"))), drain);
    EXPECT_FALSE(json_object_get_boolean(get(later.get(), "startup_succeeded")));
    EXPECT_TRUE(json_object_get_boolean(get(later.get(), "startup_interrupted")));
    EXPECT_TRUE(rpc::ManagedStopBarrier::PermitPlayerIngestionStop(player, 1, 7));
    string(ingestion.get(), "recipient_drain_id", "another-drain");
    write(player + ".ingestion-stop-permit.json", ingestion.get());
    EXPECT_FALSE(rpc::ManagedStopBarrier::PermitPlayerIngestionStop(player, 1, 7));
}

TEST_F(PartialPlayerTerminal, OneActuallyConstructedMidUsesItsOwnCounts)
{
    rpc::NativeRetirementSnapshot one;
    one.generation = 7;
    one.initializedMids = one.finalizedMids = one.finalizeCalls = one.finalizeReturns = 1;
    one.constructorUnitsCreated = one.constructorUnitsRetired = one.poolsCreated = one.poolsRetired = 1;
    one.rpcStreamsCreated = one.rpcStreamsRetired = 1;
    one.primaryReleases = 1;
    one.streamsBeforeRelease = 1;
    one.complete = one.abtUninitialized = one.samePrimary = true;
    rpc::LifecycleStatus status(player);
    ASSERT_TRUE(status.publish(rpc::ShutdownState::Stopped,
                               0,
                               2,
                               rpc::RpcDeadline::Clock::now(),
                               &one,
                               0,
                               rpc::LifecycleStatus::Startup{false, true}));
    terminalValue = load(player + ".lifecycle.json");
    saveTerminal();
    EXPECT_TRUE(rpc::ManagedStopBarrier::PermitVisorRetirement(visor, 7));
}
