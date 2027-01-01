#include <gtest/gtest.h>
#include <ChronoVisorConfiguration.h>
#include <string>

namespace
{
int parse(chronolog::VisorConfiguration& conf, const char* text)
{
    auto* root = json_tokener_parse(text);
    EXPECT_NE(root, nullptr);
    int rc = conf.parseJsonConf(root);
    json_object_put(root);
    return rc;
}
} // namespace

TEST(VisorConfig, CatalogPathParsed)
{
    chronolog::VisorConfiguration conf;
    ASSERT_EQ(parse(conf, R"({"catalog_db_path":"/data/visor/catalog.sqlite"})"), chronolog::CL_SUCCESS);
    EXPECT_EQ(conf.CATALOG_DB_PATH, "/data/visor/catalog.sqlite");
    EXPECT_NE(conf.to_String().find("/data/visor/catalog.sqlite"), std::string::npos);
}

TEST(VisorConfig, CatalogPathDefaultsWhenMissing)
{
    chronolog::VisorConfiguration conf;
    ASSERT_EQ(parse(conf, R"({"rpc_slots":8})"), chronolog::CL_SUCCESS);
    EXPECT_EQ(conf.CATALOG_DB_PATH, "visor/catalog.sqlite");
}

TEST(VisorConfig, AcquisitionLeaseSecsParsed)
{
    chronolog::VisorConfiguration conf;
    ASSERT_EQ(parse(conf, R"({"acquisition_lease_secs":30})"), chronolog::CL_SUCCESS);
    EXPECT_EQ(conf.ACQUISITION_LEASE_SECS, 30u);
    ASSERT_EQ(parse(conf, R"({"acquisition_lease_secs":3})"), chronolog::CL_SUCCESS);
    EXPECT_EQ(conf.ACQUISITION_LEASE_SECS, 3u);
}

TEST(VisorConfig, AcquisitionLeaseSecsDefaultsWhenMissing)
{
    chronolog::VisorConfiguration conf;
    ASSERT_EQ(parse(conf, R"({"rpc_slots":8})"), chronolog::CL_SUCCESS);
    EXPECT_EQ(conf.ACQUISITION_LEASE_SECS, 300u);
}

TEST(VisorConfig, AcquisitionLeaseSecsBelowThreeRefused)
{
    for(auto text: {R"({"acquisition_lease_secs":2})",
                    R"({"acquisition_lease_secs":0})",
                    R"({"acquisition_lease_secs":-5})",
                    R"({"acquisition_lease_secs":"60"})"})
    {
        chronolog::VisorConfiguration conf;
        EXPECT_EQ(parse(conf, text), chronolog::CL_ERR_INVALID_CONF) << text;
    }
}

// The lease goes to clients as a uint32_t: a value it cannot hold is refused,
// not truncated.
TEST(VisorConfig, AcquisitionLeaseSecsAboveUint32Refused)
{
    chronolog::VisorConfiguration conf;
    ASSERT_EQ(parse(conf, R"({"acquisition_lease_secs":4294967295})"), chronolog::CL_SUCCESS);
    EXPECT_EQ(conf.ACQUISITION_LEASE_SECS, 4294967295u);
    for(auto text: {R"({"acquisition_lease_secs":4294967296})", R"({"acquisition_lease_secs":9223372036854775807})"})
    {
        chronolog::VisorConfiguration refused;
        EXPECT_EQ(parse(refused, text), chronolog::CL_ERR_INVALID_CONF) << text;
    }
}

TEST(VisorConfig, EmptyCatalogPathRefused)
{
    for(auto text: {R"({"catalog_db_path":""})", R"({"catalog_db_path":5})", R"({"catalog_db_path":null})"})
    {
        chronolog::VisorConfiguration conf;
        EXPECT_EQ(parse(conf, text), chronolog::CL_ERR_INVALID_CONF) << text;
    }
}

TEST(VisorConfig, TaskClaimMaxSecsAcceptsUint32Bounds)
{
    chronolog::VisorConfiguration conf;
    ASSERT_EQ(parse(conf, R"({"task_claim_max_secs":1})"), chronolog::CL_SUCCESS);
    EXPECT_EQ(conf.TASK_CLAIM_MAX_SECS, 1u);
    EXPECT_NE(conf.to_String().find("TASK_CLAIM_MAX_SECS: 1]"), std::string::npos);
    ASSERT_EQ(parse(conf, R"({"task_claim_max_secs":4294967295})"), chronolog::CL_SUCCESS);
    EXPECT_EQ(conf.TASK_CLAIM_MAX_SECS, 4294967295u);
    EXPECT_NE(conf.to_String().find("TASK_CLAIM_MAX_SECS: 4294967295]"), std::string::npos);
}

TEST(VisorConfig, TaskClaimMaxSecsRejectsInvalidValues)
{
    for(auto text: {R"({"task_claim_max_secs":0})",
                    R"({"task_claim_max_secs":-5})",
                    R"({"task_claim_max_secs":"60"})",
                    R"({"task_claim_max_secs":4294967296})",
                    R"({"task_claim_max_secs":18446744073709551615})",
                    R"({"task_claim_max_secs":1.0})",
                    R"({"task_claim_max_secs":true})",
                    R"({"task_claim_max_secs":1e3})",
                    R"({"task_claim_max_secs":null})"})
    {
        chronolog::VisorConfiguration conf;
        EXPECT_EQ(parse(conf, text), chronolog::CL_ERR_INVALID_CONF) << text;
    }
}

TEST(VisorConfig, TaskClaimMaxSecsDefaultsWhenMissing)
{
    chronolog::VisorConfiguration conf;
    ASSERT_EQ(parse(conf, R"({"rpc_slots":8})"), chronolog::CL_SUCCESS);
    EXPECT_EQ(conf.TASK_CLAIM_MAX_SECS, 604800u);
    EXPECT_NE(conf.to_String().find("TASK_CLAIM_MAX_SECS: 604800]"), std::string::npos);
}
