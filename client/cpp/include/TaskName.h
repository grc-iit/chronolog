#ifndef CHRONOLOG_TASK_NAME_H
#define CHRONOLOG_TASK_NAME_H

#include <map>
#include <string>
#include <vector>

namespace chronolog
{
struct TaskNameInput
{
    std::string type;
    std::map<std::string, std::string> parameters, steps;
};

struct RoundedParameter
{
    std::string key, asked, used;
};

// Builds a name from the type and parameters in key byte order.
// A value in JSON number form is numeric if it is zero or its exponent with
// one digit before the decimal point is within [-9999, 9999]. Other values
// keep their original spelling. Step sizes round to the nearest multiple,
// with ties toward positive infinity.
// On error, name and rounded are empty and why identifies the offending field.
int makeTaskName(TaskNameInput const& input,
                 std::string& name,
                 std::vector<RoundedParameter>* rounded = nullptr,
                 std::string* why = nullptr);

// Pass a finite value. The returned decimal reads back as the same double,
// with either sign of zero written as 0.
std::string taskNumber(double value);
} // namespace chronolog

#endif // CHRONOLOG_TASK_NAME_H
