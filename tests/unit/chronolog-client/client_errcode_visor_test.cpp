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
