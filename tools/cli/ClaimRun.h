#ifndef CHRONOLOG_TOOLS_CLI_CLAIM_RUN_H
#define CHRONOLOG_TOOLS_CLI_CLAIM_RUN_H

#include <string>

#include "ClaimCommand.h"

namespace chronolog::claim_cli
{
// Exit codes of "chronolog-claim run" itself. Any other code is the command's.
enum class RunExit
{
    WrongUse = 115,
    Refused = 116,
    Unknown = 117,
    ClaimLost = 118,
    TimeEnded = 119
};

// Runs options.commandArgs while the task claim is current, saves the outcome
// and returns the exit code. The process must have no other thread and must
// not have made a Client, because this forks. Throws UsageError if the
// configuration cannot be read; then nothing was started.
int runCommand(Options const& options);

// Writes one line for a person to standard error. It waits if nobody reads that,
// unless a signal interrupts it.
void sayRun(std::string const& text);
} // namespace chronolog::claim_cli

#endif
