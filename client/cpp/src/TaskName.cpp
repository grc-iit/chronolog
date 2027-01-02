#include "TaskName.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <limits>
#include <optional>
#include <string_view>
#include <utility>

#include "EventFields.h"
#include "TaskClaim.h"
#include "client_errcode.h"

namespace chronolog
{
namespace
{
using WideInt = __int128;
constexpr int kMaxExponent = 9999;

struct Decimal
{
    bool negative;
    std::string digits;
    int exponent; // Scientific exponent with one digit before the point.

    bool isZero() const { return digits == "0"; }

    WideInt scale() const { return static_cast<WideInt>(exponent) + 1 - digits.size(); }
};

std::optional<Decimal> normalize(bool negative, std::string digits, WideInt exponent)
{
    auto const first = digits.find_first_not_of('0');
    if(first == std::string::npos)
    {
        return Decimal{false, "0", 0};
    }

    exponent -= first;
    if(exponent < -kMaxExponent || exponent > kMaxExponent)
    {
        return std::nullopt;
    }

    digits.erase(digits.find_last_not_of('0') + 1);
    digits.erase(0, first);
    return Decimal{negative, std::move(digits), static_cast<int>(exponent)};
}

bool consume(std::string_view& text, char leading)
{
    if(text.empty() || text.front() != leading)
    {
        return false;
    }
    text.remove_prefix(1);
    return true;
}

std::string_view consumeDigits(std::string_view& text)
{
    auto const count = std::min(text.find_first_not_of("0123456789"), text.size());
    auto const digits = text.substr(0, count);
    text.remove_prefix(count);
    return digits;
}

std::optional<Decimal> readDecimal(std::string_view text)
{
    auto const length = text.size();
    bool const negative = consume(text, '-');
    auto const integer = consumeDigits(text);
    if(integer.empty() || (integer.size() > 1 && integer.front() == '0'))
    {
        return std::nullopt;
    }

    std::string_view fraction;
    if(consume(text, '.'))
    {
        fraction = consumeDigits(text);
        if(fraction.empty())
        {
            return std::nullopt;
        }
    }

    WideInt exponent = 0;
    if(consume(text, 'e') || consume(text, 'E'))
    {
        bool const negativeExponent = consume(text, '-');
        if(!negativeExponent)
        {
            consume(text, '+');
        }
        auto const exponentDigits = consumeDigits(text);
        if(exponentDigits.empty())
        {
            return std::nullopt;
        }
        // Moving the decimal point can shift the exponent by at most the
        // input length. A larger exponent cannot normalize into range.
        auto const cap = static_cast<WideInt>(length) + kMaxExponent + 1;
        for(char const digit: exponentDigits) { exponent = std::min(exponent * 10 + (digit - '0'), cap); }
        if(negativeExponent)
        {
            exponent = -exponent;
        }
    }

    if(!text.empty())
    {
        return std::nullopt;
    }
    auto digits = std::string(integer);
    digits += fraction;
    return normalize(negative, std::move(digits), exponent + integer.size() - 1);
}

std::string writeDecimal(Decimal const& value)
{
    auto const& digits = value.digits;
    std::string text = value.negative ? "-" : "";
    if(value.exponent < -6 || value.exponent >= 21)
    {
        text += digits.front();
        if(digits.size() > 1)
        {
            text += '.';
            text.append(digits, 1);
        }
        text += 'e';
        if(value.exponent > 0)
        {
            text += '+';
        }
        text += std::to_string(value.exponent);
    }
    else if(value.exponent < 0)
    {
        text += "0.";
        text.append(-value.exponent - 1, '0');
        text += digits;
    }
    else
    {
        auto const wholeDigits = static_cast<std::size_t>(value.exponent + 1);
        if(wholeDigits >= digits.size())
        {
            text += digits;
            text.append(wholeDigits - digits.size(), '0');
        }
        else
        {
            text.append(digits, 0, wholeDigits);
            text += '.';
            text.append(digits, wholeDigits);
        }
    }
    return text;
}

bool scaleToUnits(Decimal const& value, WideInt scale, WideInt& units)
{
    units = 0;
    if(value.isZero())
    {
        return true;
    }

    for(char const digit: value.digits)
    {
        // Accumulate negative values directly so the smallest signed value fits.
        int const signedDigit = value.negative ? '0' - digit : digit - '0';
        if(__builtin_mul_overflow(units, 10, &units) || __builtin_add_overflow(units, signedDigit, &units))
        {
            return false;
        }
    }

    for(auto zeros = value.scale() - scale; zeros > 0; --zeros)
    {
        if(__builtin_mul_overflow(units, 10, &units))
        {
            return false;
        }
    }
    return true;
}

std::optional<Decimal> roundDecimal(Decimal const& value, Decimal const& step)
{
    auto const scale = value.isZero() ? step.scale() : std::min(value.scale(), step.scale());
    WideInt valueUnits, stepUnits;
    if(!scaleToUnits(value, scale, valueUnits) || !scaleToUnits(step, scale, stepUnits))
    {
        return std::nullopt;
    }

    auto const remainder = valueUnits % stepUnits;
    if(remainder == 0)
    {
        return value;
    }

    // Compare the distances to the adjacent multiples. At a tie, choose
    // the greater multiple. Subtraction avoids doubling a large remainder.
    WideInt adjustment = 0;
    if(remainder > 0 && remainder >= stepUnits - remainder)
    {
        adjustment = stepUnits;
    }
    else if(remainder < 0 && -remainder > stepUnits + remainder)
    {
        adjustment = -stepUnits;
    }

    WideInt rounded;
    if(__builtin_add_overflow(valueUnits - remainder, adjustment, &rounded))
    {
        return std::nullopt;
    }

    bool const negative = rounded < 0;
    std::array<char, 39> digits;
    auto first = digits.end();
    do {
        auto const digit = static_cast<int>(rounded % 10);
        *--first = static_cast<char>('0' + (negative ? -digit : digit));
        rounded /= 10;
    } while(rounded != 0);
    return normalize(negative, std::string(first, digits.end()), scale + (digits.end() - first) - 1);
}

void appendEncoded(std::string& name, std::string_view part)
{
    for(char const byte: part)
    {
        switch(byte)
        {
            case '/':
                name += "%2F";
                break;
            case '=':
                name += "%3D";
                break;
            case ',':
                name += "%2C";
                break;
            case '%':
                name += "%25";
                break;
            default:
                name += byte;
                break;
        }
    }
}

int invalidName(std::string* why, std::string_view field)
{
    if(why)
    {
        *why = field;
    }
    return CL_ERR_INVALID_ARG;
}
} // namespace

int makeTaskName(TaskNameInput const& input,
                 std::string& name,
                 std::vector<RoundedParameter>* rounded,
                 std::string* why)
{
    name.clear();
    if(rounded)
    {
        rounded->clear();
    }
    if(why)
    {
        why->clear();
    }
    if(input.type.empty() || !event_fields_detail::isUtf8(input.type))
    {
        return invalidName(why, "type");
    }
    for(auto const& [key, step]: input.steps)
    {
        if(input.parameters.find(key) == input.parameters.end())
        {
            return invalidName(why, key.empty() ? "key" : key);
        }
    }

    std::string encoded;
    appendEncoded(encoded, input.type);
    if(encoded.size() > kMaxTaskNameBytes)
    {
        return invalidName(why, "name");
    }

    std::vector<RoundedParameter> changes;
    char separator = '/';
    for(auto const& [key, text]: input.parameters)
    {
        if(key.empty() || !event_fields_detail::isUtf8(key) || !event_fields_detail::isUtf8(text))
        {
            return invalidName(why, key.empty() ? "key" : key);
        }

        auto const value = readDecimal(text);
        auto used = value ? writeDecimal(*value) : text;
        auto const it = input.steps.find(key);
        if(it != input.steps.end())
        {
            auto const step = readDecimal(it->second);
            if(!value || !step || step->negative || step->isZero())
            {
                return invalidName(why, key);
            }

            auto const result = roundDecimal(*value, *step);
            if(!result)
            {
                return invalidName(why, key);
            }
            auto roundedText = writeDecimal(*result);
            if(rounded && roundedText != used)
            {
                changes.push_back({key, std::move(used), roundedText});
            }
            used = std::move(roundedText);
        }

        encoded += separator;
        separator = ',';
        appendEncoded(encoded, key);
        encoded += '=';
        appendEncoded(encoded, used);
        if(encoded.size() > kMaxTaskNameBytes)
        {
            return invalidName(why, "name");
        }
    }

    name = std::move(encoded);
    if(rounded)
    {
        *rounded = std::move(changes);
    }
    return CL_SUCCESS;
}

std::string taskNumber(double value)
{
    std::array<char, std::numeric_limits<double>::max_digits10 + 16> buffer;
    auto const result =
            std::to_chars(buffer.data(), buffer.data() + buffer.size(), value, std::chars_format::scientific);
    if(result.ec != std::errc{})
    {
        return {};
    }
    auto const decimal = readDecimal({buffer.data(), static_cast<std::size_t>(result.ptr - buffer.data())});
    return decimal ? writeDecimal(*decimal) : std::string{};
}
} // namespace chronolog
