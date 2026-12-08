// The keeper's ingest window settings live in DataStoreInternals:
// ingest_window_mode ("reject" or "off"), ingest_late_bound_secs (> 0), and
// ingest_early_bound_secs (> 0). A configuration without them keeps the
// shipped defaults ("reject", 5 s, 30 s); any other mode (including "warn") or
// a non-positive bound is refused with CL_ERR_INVALID_CONF.

#include <gtest/gtest.h>

#include <json-c/json.h>

#include <string>

#include <ConfigurationBlocks.h>
#include <chronolog_errcode.h>

namespace chl = chronolog;

namespace
{
int parseInto(chl::DataStoreConf& conf, char const* json_text)
{
    json_object* json = json_tokener_parse(json_text);
    EXPECT_NE(json, nullptr) << json_text;
    if(json == nullptr)
    {
        return -1;
    }
    int const status = conf.parseJsonConf(json);
    json_object_put(json);
    return status;
}
} // namespace

TEST(IngestWindowConfig, Parsed)
{
    chl::DataStoreConf reject_conf;
    ASSERT_EQ(parseInto(reject_conf,
                        R"({"ingest_window_mode": "reject",
                            "ingest_late_bound_secs": 7,
                            "ingest_early_bound_secs": 45})"),
              chl::CL_SUCCESS);
    EXPECT_EQ(reject_conf.ingest_window_mode, chl::IngestWindowMode::Reject);
    EXPECT_EQ(reject_conf.ingest_late_bound_secs, 7);
    EXPECT_EQ(reject_conf.ingest_early_bound_secs, 45);
    std::string const reject_str = reject_conf.to_String();
    EXPECT_NE(reject_str.find("ingest_window_mode: reject"), std::string::npos) << reject_str;
    EXPECT_NE(reject_str.find("ingest_late_bound_secs: 7"), std::string::npos) << reject_str;
    EXPECT_NE(reject_str.find("ingest_early_bound_secs: 45"), std::string::npos) << reject_str;

    chl::DataStoreConf off_conf;
    ASSERT_EQ(parseInto(off_conf,
                        R"({"ingest_window_mode": "off",
                            "ingest_late_bound_secs": 1,
                            "ingest_early_bound_secs": 1})"),
              chl::CL_SUCCESS);
    EXPECT_EQ(off_conf.ingest_window_mode, chl::IngestWindowMode::Off);
    EXPECT_EQ(off_conf.ingest_late_bound_secs, 1);
    EXPECT_EQ(off_conf.ingest_early_bound_secs, 1);
    std::string const off_str = off_conf.to_String();
    EXPECT_NE(off_str.find("ingest_window_mode: off"), std::string::npos) << off_str;

    json_object* conf_template = json_object_from_file(CHRONOLOG_CONF_TEMPLATE);
    ASSERT_NE(conf_template, nullptr) << CHRONOLOG_CONF_TEMPLATE;
    json_object* keeper_json = json_object_object_get(conf_template, "chrono_keeper");
    ASSERT_NE(keeper_json, nullptr);
    json_object* keeper_internals = json_object_object_get(keeper_json, "DataStoreInternals");
    ASSERT_NE(keeper_internals, nullptr);
    EXPECT_NE(json_object_object_get(keeper_internals, "ingest_window_mode"), nullptr);
    EXPECT_NE(json_object_object_get(keeper_internals, "ingest_late_bound_secs"), nullptr);
    EXPECT_NE(json_object_object_get(keeper_internals, "ingest_early_bound_secs"), nullptr);

    chl::DataStoreConf template_conf;
    EXPECT_EQ(template_conf.parseJsonConf(keeper_internals), chl::CL_SUCCESS);
    EXPECT_EQ(template_conf.ingest_window_mode, chl::IngestWindowMode::Reject);
    EXPECT_EQ(template_conf.ingest_late_bound_secs, 5);
    EXPECT_EQ(template_conf.ingest_early_bound_secs, 30);
    json_object_put(conf_template);
}

TEST(IngestWindowConfig, DefaultsWhenMissing)
{
    chl::DataStoreConf conf;
    ASSERT_EQ(parseInto(conf, R"({"story_chunk_duration_secs": 10, "acceptance_window_secs": 15})"), chl::CL_SUCCESS);
    EXPECT_EQ(conf.ingest_window_mode, chl::IngestWindowMode::Reject);
    EXPECT_EQ(conf.ingest_late_bound_secs, 5);
    EXPECT_EQ(conf.ingest_early_bound_secs, 30);
}

TEST(IngestWindowConfig, BadModeRefused)
{
    for(char const* bad_json: {R"({"ingest_window_mode": "warn"})",
                               R"({"ingest_window_mode": "off\u0000warn"})",
                               R"({"ingest_window_mode": "reject\u0000off"})",
                               R"({"ingest_window_mode": "REJECT"})",
                               R"({"ingest_window_mode": "OFF"})",
                               R"({"ingest_window_mode": ""})",
                               R"({"ingest_window_mode": "accept"})",
                               R"({"ingest_window_mode": false})",
                               R"({"ingest_window_mode": 0})"})
    {
        chl::DataStoreConf conf;
        testing::internal::CaptureStderr();
        int const status = parseInto(conf, bad_json);
        std::string const err = testing::internal::GetCapturedStderr();
        EXPECT_EQ(status, chl::CL_ERR_INVALID_CONF) << bad_json;
        EXPECT_NE(err.find("ingest_window_mode"), std::string::npos) << bad_json << ": " << err;
    }
}

TEST(IngestWindowConfig, NonPositiveBoundRefused)
{
    for(char const* key: {"ingest_late_bound_secs", "ingest_early_bound_secs"})
    {
        for(char const* bad_val: {"0", "-1", "-30", "1.5", "\"5\"", "true", "2147483648"})
        {
            std::string const json_text = std::string("{\"") + key + "\": " + bad_val + "}";
            chl::DataStoreConf conf;
            testing::internal::CaptureStderr();
            int const status = parseInto(conf, json_text.c_str());
            std::string const err = testing::internal::GetCapturedStderr();
            EXPECT_EQ(status, chl::CL_ERR_INVALID_CONF) << json_text;
            EXPECT_NE(err.find(key), std::string::npos) << json_text << ": " << err;
        }
    }
}
