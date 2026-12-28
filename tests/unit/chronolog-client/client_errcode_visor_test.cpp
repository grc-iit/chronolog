#include <set>
#include <string>

#include <gtest/gtest.h>

#include <chronolog_errcode.h>
#include <client_errcode.h>

TEST(ClientErrcode, VisorCodes)
{
    EXPECT_EQ(chronolog::CL_ERR_DESTROY_PENDING, -30);
    EXPECT_STREQ(chronolog::to_string(chronolog::CL_ERR_DESTROY_PENDING), "CL_ERR_DESTROY_PENDING");
    EXPECT_STREQ(chronolog::to_string_client(-30), "CL_ERR_DESTROY_PENDING");
    EXPECT_EQ(chronolog::CL_ERR_NOT_REGISTERED, -113);
    EXPECT_STREQ(chronolog::to_string(chronolog::CL_ERR_NOT_REGISTERED), "CL_ERR_NOT_REGISTERED");
    EXPECT_STREQ(chronolog::to_string_server(-113), "CL_ERR_NOT_REGISTERED");
    EXPECT_EQ(chronolog::CL_ERR_NATIVE_RUNTIME_UNSUPPORTED, -28);
}

TEST(ClientErrcode, IngestWindowCodes)
{
    EXPECT_EQ(chronolog::CL_ERR_EVENT_TOO_LATE, -14);
    EXPECT_STREQ(chronolog::to_string(chronolog::CL_ERR_EVENT_TOO_LATE), "CL_ERR_EVENT_TOO_LATE");
    EXPECT_STREQ(chronolog::to_string_client(-14), "CL_ERR_EVENT_TOO_LATE");
    EXPECT_EQ(chronolog::CL_ERR_EVENT_TOO_EARLY, -15);
    EXPECT_STREQ(chronolog::to_string(chronolog::CL_ERR_EVENT_TOO_EARLY), "CL_ERR_EVENT_TOO_EARLY");
    EXPECT_STREQ(chronolog::to_string_client(-15), "CL_ERR_EVENT_TOO_EARLY");
}

TEST(ClientErrcode, TailFrontierCodeAndUniqueNames)
{
    EXPECT_EQ(chronolog::CL_ERR_FRONTIER_UNAVAILABLE, -31);
    EXPECT_STREQ(chronolog::to_string(chronolog::CL_ERR_FRONTIER_UNAVAILABLE), "CL_ERR_FRONTIER_UNAVAILABLE");
    EXPECT_STREQ(chronolog::to_string_client(-31), "CL_ERR_FRONTIER_UNAVAILABLE");
    EXPECT_EQ(chronolog::CL_ERR_QUERY_SERVICE_UNAVAILABLE, -32);
    EXPECT_STREQ(chronolog::to_string(chronolog::CL_ERR_QUERY_SERVICE_UNAVAILABLE), "CL_ERR_QUERY_SERVICE_UNAVAILABLE");
    EXPECT_STREQ(chronolog::to_string_client(-32), "CL_ERR_QUERY_SERVICE_UNAVAILABLE");
    // -29 stays reserved.
    EXPECT_STREQ(chronolog::to_string_client(-29), "UnknownClientErrorCode");

    std::set<std::string> names;
    for(int code = -32; code <= 0; ++code)
    {
        std::string const name = chronolog::to_string_client(code);
        if(code == -16 || code == -17 || code == -29)
        {
            EXPECT_EQ(name, "UnknownClientErrorCode") << code;
            continue;
        }
        EXPECT_NE(name, "UnknownClientErrorCode") << code;
        EXPECT_TRUE(names.insert(name).second) << "duplicate name " << name << " at " << code;
    }
}
