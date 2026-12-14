
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include <pybind11/operators.h>
#include <pybind11/pybind11.h>
#include <pybind11/stl.h>
#include <pybind11/stl_bind.h>

#include <chronolog_client.h>
#include "StoryTail.h"

// Declared before any binding that mentions std::vector<Event>.
// PYBIND11_MAKE_OPAQUE specializes pybind11::detail::type_caster for the type.
// Declaring it after a .def() that names the type is ill-formed-no-diagnostic-
// required: GCC picks the specialization anyway because it instantiates at end
// of translation unit, but a compiler that instantiates at the point of use
// would select the generic list_caster instead -- binding the out-parameter by
// copy, so it is never written back. Keeping the declaration first removes the
// portability hazard rather than relying on instantiation timing.
PYBIND11_MAKE_OPAQUE(std::vector<chronolog::Event>);


using chronolog::ClientPortalServiceConf;
void BindChronologClientPortalServiceConf(pybind11::module& m)
{
    pybind11::class_<ClientPortalServiceConf>(m, "ClientPortalServiceConf")
            .def(pybind11::init<const std::string&, const std::string&, uint16_t, uint16_t>());
};

using chronolog::ClientQueryServiceConf;
void BindChronologClientQueryServiceConf(pybind11::module& m)
{
    pybind11::class_<ClientQueryServiceConf>(m, "ClientQueryServiceConf")
            .def(pybind11::init<const std::string&, const std::string&, uint16_t, uint16_t>());
};


using chronolog::Durability;
using chronolog::LogEventOptions;
void BindChronologDurability(pybind11::module& m)
{
    pybind11::enum_<Durability>(m, "Durability")
            .value("Accepted", Durability::Accepted)
            .value("Durable", Durability::Durable);

    pybind11::class_<LogEventOptions>(m, "LogEventOptions")
            .def(pybind11::init<>())
            .def_readwrite("durability", &LogEventOptions::durability)
            .def_readwrite("timeout_ms", &LogEventOptions::timeout_ms)
            .def_readwrite("attempts", &LogEventOptions::attempts);
};

// True when a Python override of log_event can be called as
// log_event(record, options). One written for the one-argument API cannot;
// the signature is bound, not called, so an error raised inside the override
// is never taken for the wrong arity. An override with no signature to read
// is assumed to take both arguments.
static bool takesOptions(pybind11::function const& override)
{
    try
    {
        pybind11::module_::import("inspect").attr("signature")(override).attr("bind")(pybind11::none(),
                                                                                      pybind11::none());
        return true;
    }
    catch(pybind11::error_already_set& error)
    {
        return !error.matches(PyExc_TypeError);
    }
}

using chronolog::StoryHandle;
class PyStoryHandle: public StoryHandle
{
public:
    /* Inherit the constructors */
    using StoryHandle::log_event;
    using StoryHandle::StoryHandle;

    /* Trampoline (need one for each virtual function) */
    uint64_t log_event(std::string const& event_string) override
    {
        PYBIND11_OVERRIDE_PURE(uint64_t,    /* Return type */
                               StoryHandle, /* Parent class */
                               log_event,   /* Name of function in C++ (must match Python name) */
                               event_string /* Argument(s) */
        );
    }

    // A Python override of log_event serves both overloads, as in Python:
    // called here as log_event(record, options), it returns
    // (status, event_time), the same pair the binding below returns.
    // Without one, or with one that takes only the record (written before
    // this overload existed), the default body runs and reaches
    // log_event(record). The GIL stays held across the default body: it does
    // not block, and log_event(record) must hold it to raise when it has no
    // override.
    int log_event(std::string const& record, LogEventOptions const& options, uint64_t& event_time) override
    {
        pybind11::gil_scoped_acquire gil;
        pybind11::function override = pybind11::get_override(static_cast<StoryHandle const*>(this), "log_event");
        if(override && takesOptions(override))
        {
            auto result = override(record, options).cast<std::pair<int, uint64_t>>();
            event_time = result.second;
            return result.first;
        }
        return StoryHandle::log_event(record, options, event_time);
    }

    int playback(size_t n, std::vector<chronolog::Event>& events) override
    {
        PYBIND11_OVERRIDE(int,         /* Return type */
                          StoryHandle, /* Parent class */
                          playback,    /* Name of function in C++ (must match Python name) */
                          n,           /* Argument(s) */
                          events);
    }
};

void BindChronologStoryHandle(pybind11::module& m)
{
    pybind11::class_<StoryHandle, PyStoryHandle>(m, "StoryHandle")
            .def(pybind11::init<>())
            .def("log_event",
                 pybind11::overload_cast<std::string const&>(&StoryHandle::log_event),
                 pybind11::arg("log_string"))
            // Write `log_string` and wait until it reached options.durability.
            // Returns (status, event_time). A durable write can block for
            // options.attempts x options.timeout_ms, so the GIL is released.
            .def(
                    "log_event",
                    [](StoryHandle& self, std::string const& record, LogEventOptions const& options)
                    {
                        uint64_t event_time = 0;
                        int status;
                        {
                            pybind11::gil_scoped_release release;
                            status = self.log_event(record, options, event_time);
                        }
                        return std::make_pair(status, event_time);
                    },
                    pybind11::arg("log_string"),
                    pybind11::arg("options"))
            // The most recent `n` events of this story from the keepers'
            // memory. No resume position and no completeness claim. A
            // resumable read is Client.TailStory and StoryTail. Returns
            // CL_SUCCESS on success; events are in ascending order.
            .def("playback", &StoryHandle::playback, pybind11::arg("n"), pybind11::arg("events"));
};

PYBIND11_MAKE_OPAQUE(std::pair<int, StoryHandle>);

using chronolog::Event;
void BindChronologEvent(pybind11::module& m)
{
    pybind11::class_<Event>(m, "Event")
            .def(pybind11::init<uint64_t, uint64_t, uint32_t, const std::string&>())
            .def("time", &Event::time)
            .def("client_id", &Event::client_id)
            .def("index", &Event::index)
            .def("log_record", &Event::log_record);
};


void BindChronologEventVector(pybind11::module& m) { pybind11::bind_vector<std::vector<Event>>(m, "EventList"); };

using chronolog::HoldingBackReason;
void BindHoldingBackReason(pybind11::module& m)
{
    // Same form as Durability: a pybind11 enum Python code compares with ==
    // and prints by enumerator name (HoldingBackReason.NO_ANSWER).
    pybind11::enum_<HoldingBackReason>(m, "HoldingBackReason")
            .value("NONE", HoldingBackReason::NONE)
            .value("NO_ANSWER", HoldingBackReason::NO_ANSWER)
            .value("MODE_OFF", HoldingBackReason::MODE_OFF)
            .value("RESTART_GATE", HoldingBackReason::RESTART_GATE)
            .value("NO_ROSTER", HoldingBackReason::NO_ROSTER)
            .value("ARCHIVE_UNREADABLE", HoldingBackReason::ARCHIVE_UNREADABLE)
            .value("CLAIM", HoldingBackReason::CLAIM)
            .value("TRUNCATED", HoldingBackReason::TRUNCATED);
}

using chronolog::Client;
using chronolog::TailPosition;

// Python view of TailInfo. holding_back is a list of (keeper, reason), the
// same shape ReplayStoryInfo returns, rather than the C++ HoldingBack vector.
struct BoundTailInfo
{
    int status = chronolog::CL_ERR_UNKNOWN;
    TailPosition next{};
    uint64_t frontier = 0;
    std::vector<std::pair<std::string, chronolog::HoldingBackReason>> holding_back;
};

void BindTailPosition(pybind11::module& m)
{
    pybind11::class_<TailPosition>(m, "TailPosition")
            .def(pybind11::init<>())
            .def_readwrite("time", &TailPosition::time)
            .def_readwrite("has_id", &TailPosition::has_id)
            .def_readwrite("client_id", &TailPosition::client_id)
            .def_readwrite("index", &TailPosition::index)
            .def_static("FromStart", &TailPosition::FromStart)
            .def_static("FromTime", &TailPosition::FromTime, pybind11::arg("event_time"))
            .def_static("After", &TailPosition::After, pybind11::arg("event"))
            .def(pybind11::self == pybind11::self)
            .def(pybind11::self != pybind11::self)
            .def("__repr__",
                 [](TailPosition const& position)
                 {
                     return "TailPosition(time=" + std::to_string(position.time) +
                            ", has_id=" + (position.has_id ? "True" : "False") +
                            ", client_id=" + std::to_string(position.client_id) +
                            ", index=" + std::to_string(position.index) + ")";
                 });
}

void BindTailInfo(pybind11::module& m)
{
    pybind11::class_<BoundTailInfo>(m, "TailInfo")
            .def(pybind11::init<>())
            .def_readwrite("status", &BoundTailInfo::status)
            .def_readwrite("next", &BoundTailInfo::next)
            .def_readwrite("frontier", &BoundTailInfo::frontier)
            .def_readwrite("holding_back", &BoundTailInfo::holding_back);
}

void BindChronologClient(pybind11::module& m)
{
    pybind11::class_<Client>(m, "Client")
            .def(pybind11::init<const ClientPortalServiceConf&>())
            .def(pybind11::init<const ClientPortalServiceConf&, const ClientQueryServiceConf&>())
            .def("Connect", &Client::Connect)
            .def("Disconnect", &Client::Disconnect)
            .def("CreateChronicle", &Client::CreateChronicle)
            .def("DestroyChronicle", &Client::DestroyChronicle)
            .def("AcquireStory", &Client::AcquireStory, pybind11::return_value_policy::reference)
            .def("ReleaseStory", &Client::ReleaseStory, pybind11::arg("chronicle_name"), pybind11::arg("story_name"))
            .def("DestroyStory", &Client::DestroyStory, pybind11::arg("chronicle_name"), pybind11::arg("story_name"))
            .def("ShowChronicles", &Client::ShowChronicles)
            .def("ShowStories", &Client::ShowStories, pybind11::arg("chronicle_name"))
            .def("ReplayStory",
                 pybind11::overload_cast<std::string const&,
                                         std::string const&,
                                         uint64_t,
                                         uint64_t,
                                         std::vector<chronolog::Event>&>(&Client::ReplayStory))
            // Range read with coverage metadata. Returns
            // (status, EventList, complete_through, holding_back).
            // holding_back is a list of (keeper, HoldingBackReason). The
            // status matches ReplayStory for the same reply. A replay can
            // block for the replay budget, so the GIL is released around
            // the call.
            .def(
                    "ReplayStoryInfo",
                    [](Client& self,
                       std::string const& chronicle,
                       std::string const& story,
                       uint64_t start,
                       uint64_t end) -> std::tuple<int,
                                                   std::vector<chronolog::Event>,
                                                   uint64_t,
                                                   std::vector<std::pair<std::string, HoldingBackReason>>>
                    {
                        std::vector<chronolog::Event> events;
                        chronolog::ReplayInfo info;
                        int status;
                        {
                            pybind11::gil_scoped_release release;
                            status = self.ReplayStory(chronicle, story, start, end, events, info);
                        }
                        std::vector<std::pair<std::string, HoldingBackReason>> holding_back;
                        holding_back.reserve(info.holding_back.size());
                        for(auto const& entry: info.holding_back) holding_back.emplace_back(entry.keeper, entry.reason);
                        return {status, std::move(events), info.complete_through, std::move(holding_back)};
                    },
                    pybind11::arg("chronicle"),
                    pybind11::arg("story"),
                    pybind11::arg("start"),
                    pybind11::arg("end"))
            // Events after position and below the story frontier, plus where
            // the next call resumes. Returns (status, EventList, TailInfo).
            // TailInfo.holding_back is a list of (keeper, HoldingBackReason).
            // A call can block for the replay budget, so the GIL is released.
            .def(
                    "TailStory",
                    [](Client& self,
                       std::string const& chronicle,
                       std::string const& story,
                       TailPosition position,
                       std::size_t max_events) -> std::tuple<int, std::vector<chronolog::Event>, BoundTailInfo>
                    {
                        std::vector<chronolog::Event> events;
                        chronolog::TailInfo info;
                        int status;
                        {
                            pybind11::gil_scoped_release release;
                            status = self.TailStory(chronicle, story, position, max_events, events, info);
                        }
                        BoundTailInfo bound;
                        bound.status = info.status;
                        bound.next = info.next;
                        bound.frontier = info.frontier;
                        bound.holding_back.reserve(info.holding_back.size());
                        for(auto const& entry: info.holding_back)
                            bound.holding_back.emplace_back(entry.keeper, entry.reason);
                        return {status, std::move(events), std::move(bound)};
                    },
                    pybind11::arg("chronicle"),
                    pybind11::arg("story"),
                    pybind11::arg("position"),
                    pybind11::arg("max_events"));
};

using chronolog::StoryTail;

// The C++ StoryTail has no lock. This wrapper serializes next() and
// position() for Python threads. The mutex is taken only after the GIL
// is released, so a thread inside next() does not block another thread
// that needs the GIL, and position() does not deadlock on it. A
// position() call during next() waits until next() returns and then
// reports the position next() left.
class PyStoryTail
{
public:
    PyStoryTail(Client& client,
                std::string chronicle,
                std::string story,
                TailPosition position,
                std::size_t max_events,
                std::int64_t poll_interval_ms)
        : tail_(client,
                std::move(chronicle),
                std::move(story),
                position,
                max_events,
                std::chrono::milliseconds(poll_interval_ms))
    {}

    std::pair<int, std::vector<chronolog::Event>> next(std::int64_t max_wait_ms)
    {
        std::vector<chronolog::Event> events;
        int status;
        {
            pybind11::gil_scoped_release release;
            std::lock_guard<std::mutex> lock(mutex_);
            status = tail_.next(events, std::chrono::milliseconds(max_wait_ms));
        }
        return {status, std::move(events)};
    }

    TailPosition position()
    {
        pybind11::gil_scoped_release release;
        std::lock_guard<std::mutex> lock(mutex_);
        return tail_.position();
    }

private:
    std::mutex mutex_;
    StoryTail tail_;
};

void BindStoryTail(pybind11::module& m)
{
    pybind11::class_<PyStoryTail>(m,
                                  "StoryTail",
                                  "One StoryTail is used by one reader at a time and calls are serialized.")
            .def(pybind11::init(
                         [](Client& client,
                            std::string const& chronicle,
                            std::string const& story,
                            TailPosition const& position,
                            std::size_t max_events,
                            std::int64_t poll_interval_ms) {
                             return std::make_unique<PyStoryTail>(client,
                                                                  chronicle,
                                                                  story,
                                                                  position,
                                                                  max_events,
                                                                  poll_interval_ms);
                         }),
                 pybind11::arg("client"),
                 pybind11::arg("chronicle"),
                 pybind11::arg("story"),
                 pybind11::arg("position") = TailPosition::FromStart(),
                 pybind11::arg("max_events") = std::size_t{4096},
                 pybind11::arg("poll_interval_ms") = std::int64_t{1000},
                 pybind11::keep_alive<1, 2>())
            // Poll TailStory until a batch arrives, the wait expires, or the
            // call fails. Returns (status, EventList). The GIL is released
            // before the call is serialized with position().
            .def(
                    "next",
                    [](PyStoryTail& self, std::int64_t max_wait_ms) { return self.next(max_wait_ms); },
                    pybind11::arg("max_wait_ms"),
                    "Returns (status, EventList). One StoryTail is used by one reader at a time and calls are "
                    "serialized.")
            .def(
                    "position",
                    [](PyStoryTail& self) { return self.position(); },
                    "One StoryTail is used by one reader at a time and calls are serialized.");
}

PYBIND11_MODULE(py_chronolog_client, m)
{
    BindChronologClientPortalServiceConf(m);
    BindChronologClientQueryServiceConf(m);
    // Before StoryHandle, whose log_event(record, options) names LogEventOptions.
    BindChronologDurability(m);
    // Event, then EventList (bind_vector needs Event registered), then anything
    // whose signature mentions EventList. pybind renders a parameter's type name
    // at .def() time, so a binding registered before EventList exists shows the
    // raw C++ type in its signature and help text instead of EventList.
    BindChronologEvent(m);
    BindChronologEventVector(m);
    // Before TailInfo and Client.ReplayStoryInfo, whose signatures name
    // HoldingBackReason.
    BindHoldingBackReason(m);
    // Before TailStory and StoryTail, whose signatures name TailPosition.
    BindTailPosition(m);
    // Before Client.TailStory, whose signature names TailInfo.
    BindTailInfo(m);
    BindChronologStoryHandle(m);
    BindChronologClient(m);
    // After Client: the constructor keeps that Client alive.
    BindStoryTail(m);
}
