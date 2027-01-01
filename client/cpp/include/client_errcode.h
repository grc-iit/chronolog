#ifndef CHRONOLOG_CLIENT_ERRCODE_H
#define CHRONOLOG_CLIENT_ERRCODE_H

namespace chronolog
{

// A simple enum for client-only errors:
enum ClientErrorCode
{
    CL_SUCCESS = 0,                         // Success
    CL_ERR_UNKNOWN = -1,                    // Generic error
    CL_ERR_INVALID_ARG = -2,                // Invalid input
    CL_ERR_NOT_EXIST = -3,                  // Missing Chronicle, Story, or property
    CL_ERR_ACQUIRED = -4,                   // Already acquired; cannot be destroyed; unsafe to disconnect
    CL_ERR_NOT_ACQUIRED = -5,               // Not acquired; cannot be released
    CL_ERR_CHRONICLE_EXISTS = -6,           // Chronicle already exists
    CL_ERR_NO_KEEPERS = -7,                 // No ChronoKeepers available
    CL_ERR_NO_CONNECTION = -8,              // No connection to ChronoVisor
    CL_ERR_NOT_AUTHORIZED = -9,             // Unauthorized operation
    CL_ERR_NO_PLAYERS = -10,                // No ChronoPlayers available
    CL_ERR_NOT_READER_MODE = -11,           // Client is running in WRITER_MODE
    CL_ERR_QUERY_TIMED_OUT = -12,           // Replay query timed out
    CL_ERR_PROTOCOL_VERSION_MISMATCH = -13, // Client and server disagree on the wire-protocol version
    CL_ERR_EVENT_TOO_LATE = -14,            // Keeper refused the event: timestamp is below its admission floor
    CL_ERR_EVENT_TOO_EARLY = -15,           // Timestamp more than ingest_early_bound_secs ahead of the keeper's clock
    // -16, -17, and -29 are reserved.
    CL_ERR_PARTIAL_RESULT = -18, // Query returned fewer records than it had promised
    // A durable write (Durability::Durable) gets one of the next three codes.
    CL_ERR_DURABILITY_UNAVAILABLE = -19,     // The keeper has no WAL, its WAL failed, or it lacks the RPC.
                                             // Nothing was stored; retrying will not help until an operator acts
    CL_ERR_DURABILITY_FULL = -20,            // The WAL file system is below its reserve, or the keeper holds more
                                             // unconfirmed data than durable_cap_mb. Nothing was stored; retry later
    CL_ERR_DURABILITY_UNKNOWN = -21,         // The event may be stored: no attempt was answered, an attempt went
                                             // unanswered and a later answer could not rule out that it stored the
                                             // event, or the keeper's WAL failed while writing it and could not
                                             // erase it. A new log_event call creates a second event with a new
                                             // identity. event_time holds the event's timestamp
    CL_ERR_DEADLINE_EXCEEDED = -22,          // The local operation budget expired
    CL_ERR_OUTCOME_UNCONFIRMED = -23,        // A dispatched operation has no confirmed outcome
    CL_ERR_RPC_CAPACITY = -24,               // Owned RPC work or policy admission is unavailable
    CL_ERR_CLOCK_UNAVAILABLE = -25,          // Event time could not be read
    CL_ERR_TIMESTAMP_EXHAUSTED = -26,        // No larger local timestamp can be assigned
    CL_ERR_SHUTDOWN_INCOMPLETE = -27,        // Shutdown expired while owned work remains
    CL_ERR_NATIVE_RUNTIME_UNSUPPORTED = -28, // Preexisting native runtime cannot be adopted
    CL_ERR_DESTROY_PENDING =
            -30, // A destroy of this name is waiting for a grapher that is not registered; try again later
    CL_ERR_FRONTIER_UNAVAILABLE = -31, // A keeper of the story runs ingest_window_mode off and reports no frontier
    CL_ERR_QUERY_SERVICE_UNAVAILABLE =
            -32,                     // Reader query service failed to bind or initialize its Margo server/provider
    CL_ERR_TASK_CLAIM_HELD = -33,    // Another task claim is still running
    CL_ERR_TASK_DONE = -34,          // Task is done; name its claim number to redo it
    CL_ERR_TASK_FAILED_BEFORE = -35, // Task failed before; name its claim number to redo it
    CL_ERR_TASK_CLAIM_LOST = -36     // Number is not, or is no longer, the current task claim
};

// Convert enum value to its name (for logging)
inline const char* to_string(ClientErrorCode e)
{
    switch(e)
    {
        case CL_SUCCESS:
            return "CL_SUCCESS";
        case CL_ERR_UNKNOWN:
            return "CL_ERR_UNKNOWN";
        case CL_ERR_INVALID_ARG:
            return "CL_ERR_INVALID_ARG";
        case CL_ERR_NOT_EXIST:
            return "CL_ERR_NOT_EXIST";
        case CL_ERR_ACQUIRED:
            return "CL_ERR_ACQUIRED";
        case CL_ERR_NOT_ACQUIRED:
            return "CL_ERR_NOT_ACQUIRED";
        case CL_ERR_CHRONICLE_EXISTS:
            return "CL_ERR_CHRONICLE_EXISTS";
        case CL_ERR_NO_KEEPERS:
            return "CL_ERR_NO_KEEPERS";
        case CL_ERR_NO_CONNECTION:
            return "CL_ERR_NO_CONNECTION";
        case CL_ERR_NOT_AUTHORIZED:
            return "CL_ERR_NOT_AUTHORIZED";
        case CL_ERR_NO_PLAYERS:
            return "CL_ERR_NO_PLAYERS";
        case CL_ERR_NOT_READER_MODE:
            return "CL_ERR_NOT_READER_MODE";
        case CL_ERR_QUERY_TIMED_OUT:
            return "CL_ERR_QUERY_TIMED_OUT";
        case CL_ERR_PROTOCOL_VERSION_MISMATCH:
            return "CL_ERR_PROTOCOL_VERSION_MISMATCH";
        case CL_ERR_EVENT_TOO_LATE:
            return "CL_ERR_EVENT_TOO_LATE";
        case CL_ERR_EVENT_TOO_EARLY:
            return "CL_ERR_EVENT_TOO_EARLY";
        case CL_ERR_PARTIAL_RESULT:
            return "CL_ERR_PARTIAL_RESULT";
        case CL_ERR_DURABILITY_UNAVAILABLE:
            return "CL_ERR_DURABILITY_UNAVAILABLE";
        case CL_ERR_DURABILITY_FULL:
            return "CL_ERR_DURABILITY_FULL";
        case CL_ERR_DURABILITY_UNKNOWN:
            return "CL_ERR_DURABILITY_UNKNOWN";
        case CL_ERR_DEADLINE_EXCEEDED:
            return "CL_ERR_DEADLINE_EXCEEDED";
        case CL_ERR_OUTCOME_UNCONFIRMED:
            return "CL_ERR_OUTCOME_UNCONFIRMED";
        case CL_ERR_RPC_CAPACITY:
            return "CL_ERR_RPC_CAPACITY";
        case CL_ERR_CLOCK_UNAVAILABLE:
            return "CL_ERR_CLOCK_UNAVAILABLE";
        case CL_ERR_TIMESTAMP_EXHAUSTED:
            return "CL_ERR_TIMESTAMP_EXHAUSTED";
        case CL_ERR_SHUTDOWN_INCOMPLETE:
            return "CL_ERR_SHUTDOWN_INCOMPLETE";
        case CL_ERR_NATIVE_RUNTIME_UNSUPPORTED:
            return "CL_ERR_NATIVE_RUNTIME_UNSUPPORTED";
        case CL_ERR_DESTROY_PENDING:
            return "CL_ERR_DESTROY_PENDING";
        case CL_ERR_FRONTIER_UNAVAILABLE:
            return "CL_ERR_FRONTIER_UNAVAILABLE";
        case CL_ERR_QUERY_SERVICE_UNAVAILABLE:
            return "CL_ERR_QUERY_SERVICE_UNAVAILABLE";
        case CL_ERR_TASK_CLAIM_HELD:
            return "CL_ERR_TASK_CLAIM_HELD";
        case CL_ERR_TASK_DONE:
            return "CL_ERR_TASK_DONE";
        case CL_ERR_TASK_FAILED_BEFORE:
            return "CL_ERR_TASK_FAILED_BEFORE";
        case CL_ERR_TASK_CLAIM_LOST:
            return "CL_ERR_TASK_CLAIM_LOST";
        default:
            return "UnknownClientErrorCode";
    }
}

inline const char* to_string_client(int code)
{
    switch(static_cast<chronolog::ClientErrorCode>(code))
    {
        case CL_SUCCESS:
        case CL_ERR_UNKNOWN:
        case CL_ERR_INVALID_ARG:
        case CL_ERR_NOT_EXIST:
        case CL_ERR_ACQUIRED:
        case CL_ERR_NOT_ACQUIRED:
        case CL_ERR_CHRONICLE_EXISTS:
        case CL_ERR_NO_KEEPERS:
        case CL_ERR_NO_CONNECTION:
        case CL_ERR_NOT_AUTHORIZED:
        case CL_ERR_NO_PLAYERS:
        case CL_ERR_NOT_READER_MODE:
        case CL_ERR_QUERY_TIMED_OUT:
        case CL_ERR_PROTOCOL_VERSION_MISMATCH:
        case CL_ERR_EVENT_TOO_LATE:
        case CL_ERR_EVENT_TOO_EARLY:
        case CL_ERR_PARTIAL_RESULT:
        case CL_ERR_DURABILITY_UNAVAILABLE:
        case CL_ERR_DURABILITY_FULL:
        case CL_ERR_DURABILITY_UNKNOWN:
        case CL_ERR_DEADLINE_EXCEEDED:
        case CL_ERR_OUTCOME_UNCONFIRMED:
        case CL_ERR_RPC_CAPACITY:
        case CL_ERR_CLOCK_UNAVAILABLE:
        case CL_ERR_TIMESTAMP_EXHAUSTED:
        case CL_ERR_SHUTDOWN_INCOMPLETE:
        case CL_ERR_NATIVE_RUNTIME_UNSUPPORTED:
        case CL_ERR_DESTROY_PENDING:
        case CL_ERR_FRONTIER_UNAVAILABLE:
        case CL_ERR_QUERY_SERVICE_UNAVAILABLE:
        case CL_ERR_TASK_CLAIM_HELD:
        case CL_ERR_TASK_DONE:
        case CL_ERR_TASK_FAILED_BEFORE:
        case CL_ERR_TASK_CLAIM_LOST:
            return to_string(static_cast<chronolog::ClientErrorCode>(code));
        default:
            return "UnknownClientErrorCode";
    }
}

} // namespace chronolog

#endif // CHRONOLOG_CLIENT_ERRCODE_H
