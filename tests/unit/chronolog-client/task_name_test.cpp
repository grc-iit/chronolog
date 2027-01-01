#include <charconv>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <random>
#include <string>
#include <utility>

#include <gtest/gtest.h>
#include <json-c/json.h>

#include "TaskName.h"
#include "client_errcode.h"

namespace
{
using namespace chronolog;

std::string jsonText(json_object* value)
{
    return {json_object_get_string(value), static_cast<std::size_t>(json_object_get_string_len(value))};
}

TEST(TaskName, SharedCases)
{
    std::unique_ptr<json_object, decltype(&json_object_put)> cases(json_object_from_file(TASK_NAME_CASES_PATH),
                                                                   json_object_put);
    ASSERT_TRUE(cases);
    ASSERT_TRUE(json_object_is_type(cases.get(), json_type_array));
    ASSERT_GT(json_object_array_length(cases.get()), 0);
    for(std::size_t i = 0; i < json_object_array_length(cases.get()); ++i)
    {
        SCOPED_TRACE(i);
        auto* item = json_object_array_get_idx(cases.get(), i);
        TaskNameInput input;
        input.type = jsonText(json_object_object_get(item, "type"));
        auto* parameters = json_object_object_get(item, "parameters");
        for(std::size_t j = 0; j < json_object_array_length(parameters); ++j)
        {
            auto* pair = json_object_array_get_idx(parameters, j);
            input.parameters.emplace(jsonText(json_object_array_get_idx(pair, 0)),
                                     jsonText(json_object_array_get_idx(pair, 1)));
        }
        json_object_object_foreach(json_object_object_get(item, "steps"), key, step)
        {
            input.steps.emplace(key, jsonText(step));
        }

        std::string name = "stale";
        std::string why = "stale";
        std::vector<RoundedParameter> rounded{{"stale", "stale", "stale"}};
        auto const status = makeTaskName(input, name, &rounded, &why);
        if(auto* error = json_object_object_get(item, "error_key"))
        {
            EXPECT_EQ(status, CL_ERR_INVALID_ARG);
            EXPECT_NE(why.find(jsonText(error)), std::string::npos);
            EXPECT_TRUE(name.empty());
            EXPECT_TRUE(rounded.empty());
            continue;
        }

        EXPECT_EQ(status, CL_SUCCESS);
        EXPECT_TRUE(why.empty());
        EXPECT_EQ(name, jsonText(json_object_object_get(item, "name")));
        auto* changes = json_object_object_get(item, "rounded");
        auto const count = json_object_array_length(changes);
        EXPECT_EQ(rounded.size(), count);
        for(std::size_t j = 0; j < count && j < rounded.size(); ++j)
        {
            auto* change = json_object_array_get_idx(changes, j);
            EXPECT_EQ(rounded[j].key, jsonText(json_object_object_get(change, "key")));
            EXPECT_EQ(rounded[j].asked, jsonText(json_object_object_get(change, "asked")));
            EXPECT_EQ(rounded[j].used, jsonText(json_object_object_get(change, "used")));
        }
    }
}

TEST(TaskName, RejectsInvalidUtf8AndClearsOutputs)
{
    std::string const invalid = "\xc0\x80";
    std::string const keyWithNul("z\0key", 5);
    for(auto const& [input, expectedKey]: std::initializer_list<std::pair<TaskNameInput, std::string>>{
                {{invalid, {}, {}}, "type"},
                {{"melt", {{invalid, "1"}}, {}}, invalid},
                {{"melt", {{"a", "1"}, {keyWithNul, invalid}}, {{"a", "5"}}}, keyWithNul},
                {{"melt", {{"t", "1"}}, {{"t", invalid}}}, "t"},
        })
    {
        std::string name = "stale";
        std::string why;
        std::vector<RoundedParameter> rounded{{"stale", "stale", "stale"}};
        EXPECT_EQ(makeTaskName(input, name, &rounded, &why), CL_ERR_INVALID_ARG);
        EXPECT_NE(why.find(expectedKey), std::string::npos);
        EXPECT_TRUE(name.empty());
        EXPECT_TRUE(rounded.empty());
    }
}

TEST(TaskName, EncodesEqualsInParameterKeys)
{
    std::string name;
    ASSERT_EQ(makeTaskName({"melt", {{"t=unit", "5"}}, {}}, name), CL_SUCCESS);
    EXPECT_EQ(name, "melt/t%3Dunit=5");
}

std::string decimalThousandths(int64_t value)
{
    int64_t const magnitude = value < 0 ? -value : value;
    auto const fraction = std::to_string(1000 + magnitude % 1000).substr(1);
    auto text = (value < 0 ? "-" : "") + std::to_string(magnitude / 1000) + "." + fraction;
    text.erase(text.find_last_not_of('0') + 1);
    if(text.back() == '.')
    {
        text.pop_back();
    }
    return text;
}

TEST(TaskName, RoundsExactDecimalsAndCanReadBackTheName)
{
    std::mt19937 random(0x2030);
    std::uniform_int_distribution<int64_t> values(-1000000000, 1000000000);
    std::uniform_int_distribution<int64_t> steps(1, 1000000);
    std::string const prefix = "melt/t=";
    for(int i = 0; i < 5000; ++i)
    {
        auto const value = values(random);
        auto const step = steps(random);
        SCOPED_TRACE(::testing::Message() << value << ", " << step);
        // Work in thousandths. Floor rounds to the next lower multiple after adding half a step.
        auto const numerator = 2 * value + step;
        auto const denominator = 2 * step;
        auto const multiple = numerator / denominator - (numerator % denominator < 0);
        auto const expected = prefix + decimalThousandths(multiple * step);

        TaskNameInput input{"melt", {{"t", decimalThousandths(value)}}, {{"t", decimalThousandths(step)}}};
        std::string name;
        ASSERT_EQ(makeTaskName(input, name), CL_SUCCESS);
        ASSERT_EQ(name, expected);
        input.parameters["t"] = name.substr(prefix.size());
        std::vector<RoundedParameter> rounded;
        ASSERT_EQ(makeTaskName(input, name, &rounded), CL_SUCCESS);
        ASSERT_EQ(name, expected);
        ASSERT_TRUE(rounded.empty());
        input.steps.clear();
        ASSERT_EQ(makeTaskName(input, name, &rounded), CL_SUCCESS);
        ASSERT_EQ(name, expected);
        ASSERT_TRUE(rounded.empty());
    }
}

TEST(TaskName, FormatsFiniteDoubles)
{
    EXPECT_EQ(taskNumber(0.1), "0.1");
    EXPECT_EQ(taskNumber(-0.0), "0");
    EXPECT_EQ(taskNumber(1350.0), "1350");
    EXPECT_EQ(taskNumber(1e-6), "0.000001");
    EXPECT_EQ(taskNumber(1e21), "1e+21");
    EXPECT_EQ(taskNumber(1e-7), "1e-7");

    using Limits = std::numeric_limits<double>;
    std::pair<double, std::string> const cases[]{
            {1350.0, "1350.0"},
            {-1262.5, "-1262.50"},
            {-1.5e-9, "-0.0000000015"},
            {Limits::denorm_min(), "5e-324"},
            {std::nextafter(Limits::min(), 0.0), "2.225073858507201e-308"},
            {Limits::min(), "2.2250738585072014e-308"},
            {Limits::max(), "1.7976931348623157e308"},
    };
    for(auto const& [value, decimal]: cases)
    {
        SCOPED_TRACE(decimal);
        auto const number = taskNumber(value);
        auto const* end = number.data() + number.size();
        double parsed = 0;
        auto const result = std::from_chars(number.data(), end, parsed);
        EXPECT_EQ(result.ec, std::errc{});
        EXPECT_EQ(result.ptr, end);
        EXPECT_EQ(parsed, value);

        std::string name;
        std::string textName;
        ASSERT_EQ(makeTaskName({"melt", {{"t", number}}, {}}, name), CL_SUCCESS);
        ASSERT_EQ(makeTaskName({"melt", {{"t", decimal}}, {}}, textName), CL_SUCCESS);
        EXPECT_EQ(name, textName);
    }
}
} // namespace
