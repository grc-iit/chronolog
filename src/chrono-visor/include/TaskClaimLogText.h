#ifndef CHRONOLOG_TASK_CLAIM_LOG_TEXT_H
#define CHRONOLOG_TASK_CLAIM_LOG_TEXT_H

#include <string>
#include <string_view>

namespace chronolog
{

inline std::string taskClaimLogText(std::string_view text)
{
    constexpr char hex[] = "0123456789abcdef";
    std::string escaped;
    for(unsigned char byte: text)
    {
        // Keep log fields printable ASCII so client text cannot start a line.
        if(byte < ' ' || byte >= 0x7f)
        {
            escaped += "\\x";
            escaped += hex[byte >> 4];
            escaped += hex[byte & 0x0f];
        }
        else
        {
            if(byte == '\\' || byte == '"')
                escaped += '\\';
            escaped += static_cast<char>(byte);
        }
    }
    return escaped;
}

} // namespace chronolog

#endif // CHRONOLOG_TASK_CLAIM_LOG_TEXT_H
