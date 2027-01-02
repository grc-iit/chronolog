
#include <algorithm>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include <pybind11/operators.h>
#include <pybind11/pybind11.h>
#include <pybind11/stl.h>
#include <pybind11/stl_bind.h>

#include <RpcPolicy.h>
#include <chronolog_client.h>
#include "StoryTail.h"
#include "TaskClaims.h"
#include "TaskName.h"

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


using chronolog::AppendOutcome;
using chronolog::AppendResult;
using chronolog::Durability;
using chronolog::EventFields;
using chronolog::EventId;
using chronolog::EventLink;
using chronolog::EventPredicate;
using chronolog::FoundLink;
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

void BindAppendResult(pybind11::module& m)
{
    pybind11::enum_<AppendOutcome>(m, "AppendOutcome")
            .value("Acknowledged", AppendOutcome::Acknowledged)
            .value("NotSubmitted", AppendOutcome::NotSubmitted)
            .value("Rejected", AppendOutcome::Rejected)
            .value("Unconfirmed", AppendOutcome::Unconfirmed);

    pybind11::class_<AppendResult>(m, "AppendResult")
            .def_readonly("status", &AppendResult::status)
            .def_readonly("outcome", &AppendResult::outcome)
            .def_readonly("timestamp", &AppendResult::timestamp)
            .def_readonly("event_index", &AppendResult::event_index);
}

static std::string encodeFieldText(pybind11::handle value)
{
    // Preserve unpaired surrogates so the native UTF-8 check can reject them.
    auto encoded = pybind11::reinterpret_steal<pybind11::bytes>(
            PyUnicode_AsEncodedString(value.ptr(), "utf-8", "surrogatepass"));
    if(!encoded)
        throw pybind11::error_already_set();
    return encoded.cast<std::string>();
}

static pybind11::str decodeFieldText(std::string const& text)
{
    auto decoded =
            pybind11::reinterpret_steal<pybind11::str>(PyUnicode_DecodeUTF8(text.data(), text.size(), "surrogatepass"));
    if(!decoded)
        throw pybind11::error_already_set();
    return decoded;
}

template <typename T>
static T eventIdInteger(pybind11::handle value, char const* name)
{
    auto integer = pybind11::reinterpret_steal<pybind11::object>(PyNumber_Index(value.ptr()));
    if(!integer)
        throw pybind11::error_already_set();
    try
    {
        return integer.cast<T>();
    }
    catch(pybind11::cast_error const&)
    {
        throw pybind11::type_error(std::string(name) + " is out of range for EventId");
    }
}

static pybind11::str eventIdRepr(EventId const& id, pybind11::str (*decodeText)(std::string const&))
{
    return pybind11::str("EventId(chronicle={!r}, story={!r}, time={}, client_id={}, index={})")
            .format(decodeText(id.chronicle), decodeText(id.story), id.time, id.client_id, id.index);
}

void BindEventLink(pybind11::module& m)
{
    pybind11::class_<EventId>(m, "EventId")
            .def(pybind11::init(
                         [](pybind11::str const& chronicle,
                            pybind11::str const& story,
                            pybind11::handle time,
                            pybind11::handle client_id,
                            pybind11::handle index)
                         {
                             return EventId{encodeFieldText(chronicle),
                                            encodeFieldText(story),
                                            eventIdInteger<uint64_t>(time, "time"),
                                            eventIdInteger<chronolog::ClientId>(client_id, "client_id"),
                                            eventIdInteger<uint32_t>(index, "index")};
                         }),
                 pybind11::arg("chronicle").noconvert(),
                 pybind11::arg("story").noconvert(),
                 pybind11::arg("time"),
                 pybind11::arg("client_id"),
                 pybind11::arg("index"))
            .def_property_readonly("chronicle", [](EventId const& id) { return decodeFieldText(id.chronicle); })
            .def_property_readonly("story", [](EventId const& id) { return decodeFieldText(id.story); })
            .def_readonly("time", &EventId::time)
            .def_readonly("client_id", &EventId::client_id)
            .def_readonly("index", &EventId::index)
            .def(pybind11::self == pybind11::self)
            .def("__repr__", [](EventId const& id) { return eventIdRepr(id, decodeFieldText); });

    pybind11::class_<EventLink>(m, "EventLink")
            .def(pybind11::init([](pybind11::str const& type, EventId const& target)
                                { return EventLink{encodeFieldText(type), target}; }),
                 pybind11::arg("type").noconvert(),
                 pybind11::arg("target"))
            .def_property_readonly("type", [](EventLink const& link) { return decodeFieldText(link.type); })
            .def_readonly("target", &EventLink::target)
            .def(pybind11::self == pybind11::self)
            .def("__repr__",
                 [](EventLink const& link) {
                     return pybind11::str("EventLink(type={!r}, target={!r})")
                             .format(decodeFieldText(link.type), link.target);
                 });

    pybind11::class_<FoundLink>(m, "FoundLink")
            .def_readonly("source", &FoundLink::source)
            .def_property_readonly("type", [](FoundLink const& link) { return decodeFieldText(link.type); })
            .def_readonly("target", &FoundLink::target)
            .def(
                    "__eq__",
                    [](FoundLink const& lhs, FoundLink const& rhs)
                    { return lhs.source == rhs.source && lhs.type == rhs.type && lhs.target == rhs.target; },
                    pybind11::is_operator())
            .def("__repr__",
                 [](FoundLink const& link)
                 {
                     return pybind11::str("FoundLink(source={!r}, type={!r}, target={!r})")
                             .format(link.source, decodeFieldText(link.type), link.target);
                 });
}

static std::string pythonTypeName(pybind11::handle value)
{
    return pybind11::type::of(value).attr("__name__").cast<std::string>();
}

static EventFields
pythonEventFields(pybind11::handle kind, pybind11::handle actor, pybind11::handle attributes, pybind11::handle links)
{
    if(!pybind11::isinstance<pybind11::str>(kind))
        throw pybind11::type_error("kind must be a str, not " + pythonTypeName(kind));
    if(!pybind11::isinstance<pybind11::str>(actor))
        throw pybind11::type_error("actor must be a str, not " + pythonTypeName(actor));
    EventFields fields{encodeFieldText(kind), encodeFieldText(actor), {}, {}};
    if(!attributes.is_none())
    {
        if(!pybind11::isinstance<pybind11::dict>(attributes))
            throw pybind11::type_error("attributes must be a dict or None, not " + pythonTypeName(attributes));
        for(auto const& [key, value]: pybind11::reinterpret_borrow<pybind11::dict>(attributes))
        {
            if(!pybind11::isinstance<pybind11::str>(key))
                throw pybind11::type_error("attribute key " + pybind11::repr(key).cast<std::string>() +
                                           " must be a str, not " + pythonTypeName(key));
            if(!pybind11::isinstance<pybind11::str>(value))
                throw pybind11::type_error("attribute " + pybind11::repr(key).cast<std::string>() +
                                           " must be a str, not " + pythonTypeName(value));
            // Two keys of one dict can have the same text only if a str
            // subclass compares or hashes in its own way. The message shows
            // the text, because such a key can have its own __repr__ too.
            auto const [attribute, added] = fields.attributes.emplace(encodeFieldText(key), encodeFieldText(value));
            if(!added)
                throw pybind11::value_error("attribute " +
                                            pybind11::repr(decodeFieldText(attribute->first)).cast<std::string>() +
                                            " is given more than once");
        }
    }
    if(!links.is_none())
    {
        pybind11::iterator items;
        try
        {
            items = pybind11::iter(links);
        }
        catch(pybind11::error_already_set const& error)
        {
            if(!error.matches(PyExc_TypeError))
                throw;
            throw pybind11::type_error("links must be iterable, got " + pythonTypeName(links));
        }
        for(auto item: items)
        {
            if(!pybind11::isinstance<EventLink>(item))
                throw pybind11::type_error("links[" + std::to_string(fields.links.size()) +
                                           "] must be an EventLink, not " + pythonTypeName(item));
            fields.links.push_back(item.cast<EventLink>());
            // One link over the limit is enough for the native check to refuse
            // the event. The iterable may have no end.
            if(fields.links.size() > chronolog::event_fields_detail::kMaxLinks)
                break;
        }
    }
    return fields;
}

static std::string predicateText(pybind11::handle value, char const* key)
{
    if(!pybind11::isinstance<pybind11::str>(value))
        throw pybind11::type_error(std::string(key) + " requires str values, got " + pythonTypeName(value));
    return encodeFieldText(value);
}

[[noreturn]] static void singlePredicateItem(char const* key, char const* items, char const* type)
{
    throw pybind11::type_error(std::string(key) + " requires an iterable of " + items + ", not a single " + type);
}

static pybind11::iterator predicateItems(pybind11::handle value, char const* key, char const* items)
{
    if(pybind11::isinstance<pybind11::str>(value))
        singlePredicateItem(key, items, "str");
    auto message = [&] { return std::string(key) + " requires an iterable of items, got " + pythonTypeName(value); };
    if(pybind11::isinstance<pybind11::bytes>(value))
        throw pybind11::type_error(message());
    try
    {
        return pybind11::iter(value);
    }
    catch(pybind11::error_already_set& error)
    {
        if(!error.matches(PyExc_TypeError))
            throw;
        pybind11::raise_from(error, PyExc_TypeError, message().c_str());
        throw pybind11::error_already_set();
    }
}

template <typename T>
static T predicateEventIdInteger(pybind11::handle value, char const* name)
{
    try
    {
        return eventIdInteger<T>(value, name);
    }
    catch(pybind11::error_already_set& error)
    {
        if(!error.matches(PyExc_TypeError))
            throw;
        pybind11::raise_from(error, PyExc_TypeError, (std::string(name) + " must be an integer").c_str());
        throw pybind11::error_already_set();
    }
}

static EventPredicate pythonEventPredicate(pybind11::handle value)
{
    EventPredicate predicate;
    if(value.is_none())
        return predicate;
    if(!pybind11::isinstance<pybind11::dict>(value))
        throw pybind11::type_error("predicate must be a dict or None, not " + pythonTypeName(value));

    // An iterable supplied as a value can run Python code and mutate the dict.
    auto entries = pybind11::reinterpret_steal<pybind11::list>(PyDict_Items(value.ptr()));
    if(!entries)
        throw pybind11::error_already_set();
    // Keep one value over the limit so native validation reports the error.
    std::size_t valueCount = 0;
    for(auto entry: entries)
    {
        auto pair = pybind11::reinterpret_borrow<pybind11::tuple>(entry);
        auto key = pair[0];
        auto terms = pair[1];
        if(!pybind11::isinstance<pybind11::str>(key))
            throw pybind11::value_error("unknown predicate key " + pybind11::repr(key).cast<std::string>());
        auto const name = encodeFieldText(key);
        if(name == "kinds" || name == "actors")
        {
            auto& output = name == "kinds" ? predicate.kinds : predicate.actors;
            if(name == "actors" && pybind11::isinstance<pybind11::str>(terms))
            {
                output.push_back(encodeFieldText(terms));
                if(++valueCount > EventPredicate::kMaxValues)
                    return predicate;
            }
            else
            {
                for(auto item: predicateItems(terms, name.c_str(), "str"))
                {
                    output.push_back(predicateText(item, name.c_str()));
                    if(++valueCount > EventPredicate::kMaxValues)
                        return predicate;
                }
            }
        }
        else if(name == "attributes")
        {
            if(!pybind11::isinstance<pybind11::dict>(terms))
                throw pybind11::type_error("attributes must be a dict, not " + pythonTypeName(terms));
            for(auto const& [attr, text]: pybind11::reinterpret_borrow<pybind11::dict>(terms))
            {
                predicate.attributes.push_back({predicateText(attr, "attributes"), predicateText(text, "attributes")});
                if(++valueCount > EventPredicate::kMaxValues)
                    return predicate;
            }
        }
        else if(name == "link_to")
        {
            static constexpr char items[] = "EventLink, EventId or str";
            if(pybind11::isinstance<EventLink>(terms))
                singlePredicateItem("link_to", items, "EventLink");
            if(pybind11::isinstance<EventId>(terms))
                singlePredicateItem("link_to", items, "EventId");
            for(auto item: predicateItems(terms, "link_to", items))
            {
                if(pybind11::isinstance<EventLink>(item))
                {
                    auto const& link = item.cast<EventLink const&>();
                    // Native validation rejects a term with neither type nor target.
                    if(link.type.empty())
                        predicate.links.emplace_back();
                    else
                        predicate.links.push_back({link.type, link.target});
                }
                else if(pybind11::isinstance<EventId>(item))
                    predicate.links.push_back({{}, item.cast<EventId const&>()});
                else if(pybind11::isinstance<pybind11::str>(item))
                    predicate.links.push_back({encodeFieldText(item), std::nullopt});
                else
                    throw pybind11::type_error("link_to items must be EventLink, EventId or str, not " +
                                               pythonTypeName(item));
                if(++valueCount > EventPredicate::kMaxValues)
                    return predicate;
            }
        }
        else if(name == "event_ids")
        {
            static constexpr char items[] = "(time, client_id, index) tuples";
            if(pybind11::isinstance<pybind11::tuple>(terms) && PyTuple_GET_SIZE(terms.ptr()) == 3 &&
               !PyTuple_Check(PyTuple_GET_ITEM(terms.ptr(), 0)) && !PyTuple_Check(PyTuple_GET_ITEM(terms.ptr(), 1)) &&
               !PyTuple_Check(PyTuple_GET_ITEM(terms.ptr(), 2)))
                singlePredicateItem("event_ids", items, "tuple");
            for(auto item: predicateItems(terms, "event_ids", items))
            {
                if(!pybind11::isinstance<pybind11::tuple>(item) || PyTuple_GET_SIZE(item.ptr()) != 3)
                    throw pybind11::type_error("event_ids items must be (time, client_id, index) tuples");
                auto id = pybind11::reinterpret_borrow<pybind11::tuple>(item);
                predicate.event_ids.push_back(
                        {predicateEventIdInteger<uint64_t>(id[0], "event_ids time"),
                         predicateEventIdInteger<chronolog::ClientId>(id[1], "event_ids client_id"),
                         predicateEventIdInteger<uint32_t>(id[2], "event_ids index")});
                if(++valueCount > EventPredicate::kMaxValues)
                    return predicate;
            }
        }
        else
            throw pybind11::value_error("unknown predicate key " + pybind11::repr(key).cast<std::string>());
    }
    return predicate;
}

static constexpr char predicateDoc[] =
        "This client must acquire the story before reading. Otherwise the read returns CL_ERR_NOT_ACQUIRED.\n\n"
        "predicate is a dict. None and {} match every event. An empty list or dict under a key adds no condition. "
        "An event must match every key with a condition.\n"
        "kinds takes an iterable of str and actors takes a str or an iterable of str. "
        "event_ids takes an iterable of (time, client_id, index) tuples. For each of these keys, any listed value "
        "matches.\n"
        "attributes takes a dict of str to str. Every key and value must match.\n"
        "link_to takes an iterable. Every item must match. An EventLink matches type and target on the same link, "
        "an EventId matches the target, and a str matches the type. An EventLink must have a nonempty type. "
        "link_to=[A, B] requires a link to A and a link to B.\n\n"
        "Wrong types raise TypeError. Unknown keys raise ValueError. The read returns CL_ERR_INVALID_ARG and sends "
        "no request for values that exceed a limit, are empty where a value is required, or are invalid UTF-8.";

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

using chronolog::CL_ERR_DEADLINE_EXCEEDED;
using chronolog::CL_ERR_NOT_ACQUIRED;
using chronolog::CL_ERR_OUTCOME_UNCONFIRMED;
using chronolog::CL_ERR_PARTIAL_RESULT;
using chronolog::CL_ERR_RPC_CAPACITY;
using chronolog::CL_ERR_UNKNOWN;
using chronolog::CL_SUCCESS;
using chronolog::Client;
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

// Story handle lifetime across a GIL release.
//
// Client::AcquireStory returns a borrowed pointer. The native client frees it
// once a ReleaseStory of that story or a Disconnect returns CL_SUCCESS, and
// callers must synchronize handle calls against both (chronolog_client.h,
// above enum AppendOutcome). With the GIL released, one Python thread can
// reach that release while another holds the pointer or is still receiving
// it from AcquireStory. Every Client in a process shares one native context
// (ChronologClientImpl::GetClientImplInstance), so a release through any
// Client can free a handle another Client acquired. The lock below is
// therefore one per process.
//
// Lock order: the GIL is released first, then handleLifetime is taken, and
// it is dropped before the GIL is taken back. No thread waits for the GIL
// while holding handleLifetime, and no thread waits for handleLifetime while
// holding the GIL, so the two cannot deadlock.
//
// The wait for handleLifetime is bounded by the call's own budget from the
// default RpcTimeoutPolicy (RpcPolicy.h). Python has no way to set another
// policy: Client::SetRpcTimeoutPolicy is not bound. A call that cannot take
// the lock in time returns the code its native call gives when the budget
// runs out before anything is sent, and touches no handle.

// A reader/writer lock with deadlines that prefers writers: once an
// exclusive waiter is queued, no new shared holder enters, so a stream of
// handle calls cannot hold off a ReleaseStory. Each shared holder leaves
// within its own bounded native call. An exclusive waiter whose deadline
// passes leaves the queue and lets the blocked shared waiters in.
class HandleLifetimeLock
{
public:
    using Clock = std::chrono::steady_clock;

    // now() + budget, saturated at time_point::max(). A durable write's
    // budget (attempts x timeout_ms) can exceed what Clock::duration holds,
    // and a sum that overflowed would put the deadline in the past. Same
    // rule as rpc::RpcDeadline::fromStart.
    static Clock::time_point deadlineAfter(std::chrono::milliseconds budget)
    {
        constexpr auto maxBudget = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::duration::max());
        if(budget >= maxBudget)
            return Clock::time_point::max();
        auto const duration = std::chrono::duration_cast<Clock::duration>(budget);
        auto const now = Clock::now();
        return now > Clock::time_point::max() - duration ? Clock::time_point::max() : now + duration;
    }

    bool lockSharedUntil(Clock::time_point deadline)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        if(!changed_.wait_until(lock, deadline, [this] { return !writer_ && writersWaiting_ == 0; }))
            return false;
        ++readers_;
        return true;
    }

    void unlockShared()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if(--readers_ == 0)
            changed_.notify_all();
    }

    bool lockUntil(Clock::time_point deadline)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        ++writersWaiting_;
        bool const taken = changed_.wait_until(lock, deadline, [this] { return !writer_ && readers_ == 0; });
        --writersWaiting_;
        if(!taken)
        {
            changed_.notify_all();
            return false;
        }
        writer_ = true;
        return true;
    }

    void unlock()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        writer_ = false;
        changed_.notify_all();
    }

private:
    std::mutex mutex_;
    std::condition_variable changed_;
    std::size_t readers_ = 0;
    std::size_t writersWaiting_ = 0;
    bool writer_ = false;
};

class SharedLifetime
{
public:
    SharedLifetime(HandleLifetimeLock& lock, std::chrono::milliseconds budget)
        : lock_(lock)
        , held_(lock.lockSharedUntil(HandleLifetimeLock::deadlineAfter(budget)))
    {}
    ~SharedLifetime()
    {
        if(held_)
            lock_.unlockShared();
    }
    SharedLifetime(SharedLifetime const&) = delete;
    SharedLifetime& operator=(SharedLifetime const&) = delete;
    bool held() const { return held_; }

private:
    HandleLifetimeLock& lock_;
    bool held_;
};

class ExclusiveLifetime
{
public:
    ExclusiveLifetime(HandleLifetimeLock& lock, std::chrono::milliseconds budget)
        : lock_(lock)
        , held_(lock.lockUntil(HandleLifetimeLock::deadlineAfter(budget)))
    {}
    ~ExclusiveLifetime()
    {
        if(held_)
            lock_.unlock();
    }
    ExclusiveLifetime(ExclusiveLifetime const&) = delete;
    ExclusiveLifetime& operator=(ExclusiveLifetime const&) = delete;
    bool held() const { return held_; }

private:
    HandleLifetimeLock& lock_;
    bool held_;
};

// Budgets of the default policy, the one every Python Client runs with.
static std::chrono::milliseconds controlBudget()
{
    return std::chrono::milliseconds(chronolog::RpcTimeoutPolicy{}.control_ms);
}
static std::chrono::milliseconds appendBudget()
{
    return std::chrono::milliseconds(chronolog::RpcTimeoutPolicy{}.append_ms);
}
static std::chrono::milliseconds tailBudget()
{
    return std::chrono::milliseconds(chronolog::RpcTimeoutPolicy{}.tail_ms);
}
// Same budget as StoryHandleImpl::log_event(record, options): append_ms for
// an accepted write, attempts x timeout_ms for a durable one, capped where
// the clock would overflow (deadlineAfter then saturates).
static std::chrono::milliseconds writeBudget(LogEventOptions const& options)
{
    if(options.durability != chronolog::Durability::Durable)
        return appendBudget();
    uint64_t const budget = uint64_t(options.timeout_ms) * options.attempts;
    uint64_t const cap = uint64_t(
            std::chrono::duration_cast<std::chrono::milliseconds>(HandleLifetimeLock::Clock::duration::max()).count());
    return std::chrono::milliseconds(std::min(budget, cap));
}

struct AcquiredSlot
{
    StoryHandle* native;
    std::string chronicle;
    std::string story;
    bool valid; // guarded by handleLifetime: read shared, written exclusive
};

class StoryReleasedError: public std::runtime_error
{
public:
    explicit StoryReleasedError(AcquiredSlot const& slot)
        : std::runtime_error("StoryHandle for chronicle '" + slot.chronicle + "' story '" + slot.story +
                             "' was ended by ReleaseStory or Disconnect; acquire the story again")
    {}
};

class HandleRegistry
{
public:
    // Shared: a call that uses a native StoryHandle, and AcquireStory until
    // its result is tracked. Exclusive: ReleaseStory, DestroyStory and
    // Disconnect.
    HandleLifetimeLock handleLifetime;

    // Caller holds handleLifetime shared.
    std::shared_ptr<AcquiredSlot> track(StoryHandle* native, std::string const& chronicle, std::string const& story)
    {
        auto slot = std::make_shared<AcquiredSlot>(AcquiredSlot{native, chronicle, story, true});
        std::lock_guard<std::mutex> lock(slotsMutex_);
        slots_.erase(std::remove_if(slots_.begin(),
                                    slots_.end(),
                                    [](std::weak_ptr<AcquiredSlot> const& entry) { return entry.expired(); }),
                     slots_.end());
        slots_.push_back(slot);
        return slot;
    }

    // Caller holds handleLifetime exclusive. A null story ends every handle.
    void end(std::string const* chronicle, std::string const* story)
    {
        std::lock_guard<std::mutex> lock(slotsMutex_);
        for(auto const& entry: slots_)
            if(auto slot = entry.lock(); slot && (!story || (slot->chronicle == *chronicle && slot->story == *story)))
                slot->valid = false;
    }

private:
    std::mutex slotsMutex_;
    std::vector<std::weak_ptr<AcquiredSlot>> slots_;
};

// Never destroyed, so a handle freed during interpreter shutdown still finds it.
static HandleRegistry& handleRegistry()
{
    static HandleRegistry* registry = new HandleRegistry;
    return *registry;
}

// A ReleaseStory or Disconnect that returned CL_SUCCESS has freed the
// handles. One with an unknown outcome may free them later on a native
// worker (RpcPending::wait gives up at the deadline while the work goes on),
// so those handles are ended too. Acquiring a story that is still held
// returns its handle again. A CL_ERR_DEADLINE_EXCEEDED from the binding's own
// lock wait returns before the native call and ends nothing.
static bool mayHaveEndedHandles(int status)
{
    return status == CL_SUCCESS || status == CL_ERR_OUTCOME_UNCONFIRMED || status == CL_ERR_DEADLINE_EXCEEDED;
}

// The Python object AcquireStory returns. It owns a reference to the Client,
// which keeps the native context alive while the handle is reachable, and
// checks under handleLifetime that its story was not released before it
// touches the native pointer. Its methods block on the lock and on RPCs, so
// they are called with the GIL released.
class AcquiredStoryHandle final: public StoryHandle
{
public:
    AcquiredStoryHandle(std::shared_ptr<Client> client, std::shared_ptr<AcquiredSlot> slot)
        : client_(std::move(client))
        , slot_(std::move(slot))
    {}

    using StoryHandle::log_event;

    // On a lock timeout each returns what its native call returns when the
    // budget is gone before anything is sent. StoryHandleImpl::log_event(record)
    // returns 0 for an unacknowledged append. The options overload and both
    // StoryHandleImpl::append_event overloads report CL_ERR_DEADLINE_EXCEEDED.
    // StoryHandleImpl::playback returns that code from RpcRuntime::reserve
    // and leaves `events` alone.
    uint64_t log_event(std::string const& record) override
    {
        SharedLifetime lock(handleRegistry().handleLifetime, appendBudget());
        if(!lock.held())
            return 0;
        return live().log_event(record);
    }

    int log_event(std::string const& record, LogEventOptions const& options, uint64_t& event_time) override
    {
        SharedLifetime lock(handleRegistry().handleLifetime, writeBudget(options));
        if(!lock.held())
        {
            event_time = 0;
            return CL_ERR_DEADLINE_EXCEEDED;
        }
        return live().log_event(record, options, event_time);
    }

    chronolog::AppendResult append_event(std::string const& payload) override
    {
        SharedLifetime lock(handleRegistry().handleLifetime, appendBudget());
        if(!lock.held())
            return {CL_ERR_DEADLINE_EXCEEDED, chronolog::AppendOutcome::NotSubmitted, 0, 0};
        return live().append_event(payload);
    }

    AppendResult
    append_event(std::string const& record, EventFields const& fields, LogEventOptions const& options) override
    {
        SharedLifetime lock(handleRegistry().handleLifetime, writeBudget(options));
        if(!lock.held())
            return {canBeSent(record, fields, options) ? CL_ERR_DEADLINE_EXCEEDED : chronolog::CL_ERR_INVALID_ARG,
                    AppendOutcome::NotSubmitted,
                    0,
                    0};
        return live().append_event(record, fields, options);
    }

    int playback(size_t n, std::vector<chronolog::Event>& events) override
    {
        SharedLifetime lock(handleRegistry().handleLifetime, tailBudget());
        if(!lock.held())
            return CL_ERR_DEADLINE_EXCEEDED;
        return live().playback(n, events);
    }

private:
    // The checks StoryHandleImpl::append_event makes before it looks at its
    // budget.
    static bool canBeSent(std::string const& record, EventFields const& fields, LogEventOptions const& options)
    {
        bool const durable = options.durability == Durability::Durable;
        return !record.empty() && (durable || options.durability == Durability::Accepted) &&
               (!durable || (options.attempts != 0 && options.timeout_ms != 0)) &&
               chronolog::checkEventFields(fields) == CL_SUCCESS;
    }

    StoryHandle& live() const
    {
        if(!slot_->valid)
            throw StoryReleasedError(*slot_);
        return *slot_->native;
    }

    std::shared_ptr<Client> client_;
    std::shared_ptr<AcquiredSlot> slot_;
};

void BindChronologStoryHandle(pybind11::module& m)
{
    pybind11::class_<StoryHandle, PyStoryHandle>(m, "StoryHandle")
            .def(pybind11::init<>())
            // log_event(record) on a handle from AcquireStory waits on the
            // keeper append for up to append_ms, so the GIL is released.
            // Arguments are already C++ here. A Python subclass is called
            // with the GIL held, as before.
            .def(
                    "log_event",
                    [](StoryHandle& self, std::string const& log_string)
                    {
                        auto* acquired = dynamic_cast<AcquiredStoryHandle*>(&self);
                        if(!acquired)
                            return self.log_event(log_string);
                        pybind11::gil_scoped_release release;
                        return acquired->log_event(log_string);
                    },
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
            .def(
                    "append_event",
                    [](StoryHandle& self,
                       pybind11::handle record,
                       pybind11::handle kind,
                       pybind11::handle actor,
                       pybind11::handle attributes,
                       pybind11::handle links,
                       LogEventOptions const* options)
                    {
                        bool const isText = pybind11::isinstance<pybind11::str>(record);
                        if(!isText && !pybind11::isinstance<pybind11::bytes>(record))
                            throw pybind11::type_error("record must be a str or bytes, not " + pythonTypeName(record));
                        auto const payload = isText ? std::string(pybind11::reinterpret_borrow<pybind11::str>(record))
                                                    : record.cast<std::string>();
                        auto const fields = pythonEventFields(kind, actor, attributes, links);
                        auto const nativeOptions = options ? *options : LogEventOptions{};
                        // The legacy Python log_event callback takes str and decodes UTF-8.
                        // Acquired handles send the record bytes directly to the keeper.
                        auto* acquired = dynamic_cast<AcquiredStoryHandle*>(&self);
                        if(!acquired)
                            return self.append_event(payload, fields, nativeOptions);
                        pybind11::gil_scoped_release release;
                        return acquired->append_event(payload, fields, nativeOptions);
                    },
                    pybind11::arg("record"),
                    pybind11::arg("kind") = "",
                    pybind11::arg("actor") = "",
                    pybind11::arg("attributes") = pybind11::none(),
                    pybind11::arg("links") = pybind11::none(),
                    pybind11::arg("options") = pybind11::none())
            // The most recent `n` events of this story from the keepers'
            // memory. No resume position and no completeness claim. A
            // resumable read is Client.TailStory and StoryTail. Returns
            // CL_SUCCESS on success; events are in ascending order.
            //
            // The gather waits on the keepers, so the GIL is released and the
            // result lands in a native vector first. The caller's list is
            // then left as the direct call would have left it.
            // StoryHandleImpl::playback returns CL_ERR_NOT_ACQUIRED or
            // CL_ERR_RPC_CAPACITY before it touches its output
            // (StorytellerClient.cpp), and AcquiredStoryHandle returns
            // CL_ERR_DEADLINE_EXCEEDED without calling it when the lock wait
            // runs out. Every other path runs gather_story_tail, which clears
            // the output first (KeeperTailReader.cpp) and, when it returns one
            // of those three statuses, adds nothing. So the staged vector
            // still holding its one placeholder means the output was not
            // touched.
            .def(
                    "playback",
                    [](StoryHandle& self, size_t n, std::vector<chronolog::Event>& events)
                    {
                        auto* acquired = dynamic_cast<AcquiredStoryHandle*>(&self);
                        if(!acquired)
                            return self.playback(n, events);
                        std::vector<chronolog::Event> staged(1);
                        int status;
                        {
                            pybind11::gil_scoped_release release;
                            status = acquired->playback(n, staged);
                        }
                        bool untouched = (status == CL_ERR_NOT_ACQUIRED || status == CL_ERR_RPC_CAPACITY ||
                                          status == CL_ERR_DEADLINE_EXCEEDED) &&
                                         !staged.empty();
                        if(!untouched)
                            events.swap(staged);
                        return status;
                    },
                    pybind11::arg("n"),
                    pybind11::arg("events"));

    // Not constructible from Python. AcquireStory returns one.
    pybind11::class_<AcquiredStoryHandle, StoryHandle>(m, "AcquiredStoryHandle");
    pybind11::register_exception<StoryReleasedError>(m, "StoryReleasedError", PyExc_RuntimeError);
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
            // log_record() decodes the record as UTF-8 and raises
            // UnicodeDecodeError when it cannot. log_record_bytes() returns
            // the raw bytes, including invalid UTF-8 and embedded NUL.
            .def("log_record", &Event::log_record)
            .def("log_record_bytes",
                 [](Event const& event)
                 {
                     std::string const& record = event.log_record();
                     return pybind11::bytes(record.data(), record.size());
                 })
            .def("kind", [](Event const& event) { return event.fields().kind; })
            .def("actor", [](Event const& event) { return event.fields().actor; })
            .def("attributes", [](Event const& event) { return event.fields().attributes; })
            .def("links", [](Event const& event) { return event.fields().links; });
};


void BindChronologEventVector(pybind11::module& m) { pybind11::bind_vector<std::vector<Event>>(m, "EventList"); };

using chronolog::HoldingBackReason;

static std::vector<std::pair<std::string, HoldingBackReason>>
pythonHoldingBack(std::vector<chronolog::HoldingBack> const& entries)
{
    std::vector<std::pair<std::string, HoldingBackReason>> holdingBack;
    holdingBack.reserve(entries.size());
    for(auto const& entry: entries) holdingBack.emplace_back(entry.keeper, entry.reason);
    return holdingBack;
}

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

using chronolog::TaskClaim;
using chronolog::TaskClaimList;
using chronolog::TaskClaimReply;
using chronolog::TaskClaimRequest;
using chronolog::TaskClaimState;

static uint64_t taskClaimInteger(pybind11::handle value, char const* name)
{
    if(!PyLong_Check(value.ptr()) || PyBool_Check(value.ptr()))
        throw pybind11::type_error(std::string(name) + " must be an integer");
    auto const number = PyLong_AsUnsignedLongLong(value.ptr());
    if(PyErr_Occurred())
    {
        PyErr_Clear();
        throw pybind11::type_error(std::string(name) + " must be between 0 and 2**64 - 1");
    }
    return number;
}

static std::string taskClaimText(pybind11::handle value)
{
    Py_ssize_t size = 0;
    auto const* text = PyUnicode_AsUTF8AndSize(value.ptr(), &size);
    if(!text)
        throw pybind11::error_already_set();
    return {text, static_cast<std::size_t>(size)};
}

static std::optional<std::string> taskClaimNote(std::optional<pybind11::str> const& note)
{
    if(!note)
        return std::nullopt;
    return taskClaimText(*note);
}

static std::vector<TaskClaimState> taskClaimStates(pybind11::handle value)
{
    if(value.is_none())
        return {};
    if(!pybind11::isinstance<pybind11::list>(value))
        throw pybind11::type_error("states must be a list of TaskClaimState");
    std::vector<TaskClaimState> states;
    auto const items = pybind11::reinterpret_borrow<pybind11::list>(value);
    states.reserve(items.size());
    for(auto item: items)
    {
        if(!pybind11::isinstance<TaskClaimState>(item))
            throw pybind11::type_error("states must contain only TaskClaimState values");
        states.push_back(item.cast<TaskClaimState>());
    }
    return states;
}

static pybind11::str taskClaimReprText(std::string const& text)
{
    // Escape malformed UTF-8 from a reply so repr can still show the claim.
    auto decoded = pybind11::reinterpret_steal<pybind11::str>(
            PyUnicode_DecodeUTF8(text.data(), text.size(), "backslashreplace"));
    if(!decoded)
        throw pybind11::error_already_set();
    return decoded;
}

static void BindTaskClaimTypes(pybind11::module& m)
{
    pybind11::enum_<TaskClaimState>(m, "TaskClaimState")
            .value("Held", TaskClaimState::Held)
            .value("Done", TaskClaimState::Done)
            .value("Failed", TaskClaimState::Failed)
            .value("Released", TaskClaimState::Released)
            .value("Replaced", TaskClaimState::Replaced)
            .value("Expired", TaskClaimState::Expired);

    pybind11::class_<TaskClaim>(m, "TaskClaim")
            .def_readonly("chronicle", &TaskClaim::chronicle)
            .def_readonly("task", &TaskClaim::task)
            .def_readonly("holder", &TaskClaim::holder)
            .def_readonly("note", &TaskClaim::note)
            .def_readonly("request_id", &TaskClaim::request_id)
            .def_readonly("number", &TaskClaim::number)
            .def_readonly("claimed_at", &TaskClaim::claimed_at)
            .def_readonly("until", &TaskClaim::until)
            .def_readonly("state", &TaskClaim::state)
            .def_readonly("result", &TaskClaim::result)
            .def("__repr__",
                 [](TaskClaim const& claim)
                 {
                     pybind11::object result = pybind11::none();
                     if(claim.result)
                         result = eventIdRepr(*claim.result, taskClaimReprText);
                     return pybind11::str(
                                    "TaskClaim(chronicle={!r}, task={!r}, holder={!r}, note={!r}, request_id={!r}, "
                                    "number={}, claimed_at={}, until={}, state={}, result={!s})")
                             .format(taskClaimReprText(claim.chronicle),
                                     taskClaimReprText(claim.task),
                                     taskClaimReprText(claim.holder),
                                     taskClaimReprText(claim.note),
                                     taskClaimReprText(claim.request_id),
                                     claim.number,
                                     claim.claimed_at,
                                     claim.until,
                                     chronolog::to_string(claim.state),
                                     result);
                 });

    pybind11::class_<TaskClaimReply>(m, "TaskClaimReply")
            .def_readonly("status", &TaskClaimReply::status)
            .def_readonly("own", &TaskClaimReply::own)
            .def_readonly("now", &TaskClaimReply::now)
            .def_readonly("request_id", &TaskClaimReply::request_id)
            .def_readonly("claim", &TaskClaimReply::claim)
            .def_readonly("previous", &TaskClaimReply::previous)
            .def("left", &TaskClaimReply::left)
            .def("__repr__",
                 [](TaskClaimReply const& reply)
                 {
                     return pybind11::str("TaskClaimReply(status={}, own={}, now={}, request_id={!r}, "
                                          "claim={!r}, previous={!r})")
                             .format(reply.status,
                                     reply.own,
                                     reply.now,
                                     taskClaimReprText(reply.request_id),
                                     reply.claim,
                                     reply.previous);
                 });

    pybind11::class_<TaskClaimList>(m, "TaskClaimList")
            .def_readonly("status", &TaskClaimList::status)
            .def_readonly("now", &TaskClaimList::now)
            .def_readonly("claims", &TaskClaimList::claims)
            .def_readonly("more", &TaskClaimList::more)
            .def("__repr__",
                 [](TaskClaimList const& list)
                 {
                     return pybind11::str("TaskClaimList(status={}, now={}, claims={!r}, more={})")
                             .format(list.status, list.now, list.claims, list.more);
                 });

    m.attr("CL_ERR_TASK_CLAIM_HELD") = int(chronolog::CL_ERR_TASK_CLAIM_HELD);
    m.attr("CL_ERR_TASK_DONE") = int(chronolog::CL_ERR_TASK_DONE);
    m.attr("CL_ERR_TASK_FAILED_BEFORE") = int(chronolog::CL_ERR_TASK_FAILED_BEFORE);
    m.attr("CL_ERR_TASK_CLAIM_LOST") = int(chronolog::CL_ERR_TASK_CLAIM_LOST);
}

static TaskClaimRequest taskClaimRequest(pybind11::str const& chronicle,
                                         pybind11::str const& task,
                                         pybind11::str const& holder,
                                         pybind11::handle seconds,
                                         pybind11::str const& note,
                                         pybind11::str const& requestId,
                                         pybind11::handle after)
{
    return {taskClaimText(chronicle),
            taskClaimText(task),
            taskClaimText(holder),
            taskClaimInteger(seconds, "seconds"),
            taskClaimText(note),
            taskClaimText(requestId),
            taskClaimInteger(after, "after")};
}

// For the calls whose success says that the caller holds the task now. The
// client has compared the time the call took with the time the claim had left,
// but another thread can keep the GIL until the claim is over. So compare once
// more with the GIL back.
template <typename Call>
static TaskClaimReply holdTaskClaim(Call const& call)
{
    auto const start = std::chrono::steady_clock::now();
    TaskClaimReply reply;
    {
        pybind11::gil_scoped_release release;
        reply = call();
    }
    auto const taken =
            std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count();
    if(reply.status != CL_SUCCESS || static_cast<uint64_t>(taken) < reply.left())
        return reply;
    TaskClaimReply unconfirmed;
    unconfirmed.status = CL_ERR_OUTCOME_UNCONFIRMED;
    unconfirmed.request_id = std::move(reply.request_id);
    return unconfirmed;
}

static void BindTaskClaimCalls(pybind11::class_<Client, std::shared_ptr<Client>>& client)
{
    client.def(
                  "ClaimTask",
                  [](Client& self,
                     pybind11::str const& chronicle,
                     pybind11::str const& task,
                     pybind11::str const& holder,
                     pybind11::handle seconds,
                     pybind11::str const& note,
                     pybind11::str const& requestId,
                     pybind11::handle after)
                  {
                      auto const request = taskClaimRequest(chronicle, task, holder, seconds, note, requestId, after);
                      return holdTaskClaim([&] { return self.ClaimTask(request); });
                  },
                  pybind11::arg("chronicle").noconvert(),
                  pybind11::arg("task").noconvert(),
                  pybind11::arg("holder").noconvert(),
                  pybind11::arg("seconds"),
                  pybind11::arg("note").noconvert() = "",
                  pybind11::arg("request_id").noconvert() = "",
                  pybind11::arg("after") = 0)
            .def(
                    "ExtendTaskClaim",
                    [](Client& self,
                       pybind11::str const& chronicle,
                       pybind11::str const& task,
                       pybind11::handle number,
                       pybind11::handle seconds,
                       std::optional<pybind11::str> const& note)
                    {
                        auto const nativeChronicle = taskClaimText(chronicle);
                        auto const nativeTask = taskClaimText(task);
                        auto const nativeNumber = taskClaimInteger(number, "number");
                        auto const nativeSeconds = taskClaimInteger(seconds, "seconds");
                        auto const nativeNote = taskClaimNote(note);
                        return holdTaskClaim(
                                [&] {
                                    return self.ExtendTaskClaim(nativeChronicle,
                                                                nativeTask,
                                                                nativeNumber,
                                                                nativeSeconds,
                                                                nativeNote);
                                });
                    },
                    pybind11::arg("chronicle").noconvert(),
                    pybind11::arg("task").noconvert(),
                    pybind11::arg("number"),
                    pybind11::arg("seconds"),
                    pybind11::arg("note").noconvert() = pybind11::none(),
                    "Extend the task claim. None keeps the saved note. An empty string clears it.")
            .def(
                    "FinishTaskClaim",
                    [](Client& self,
                       pybind11::str const& chronicle,
                       pybind11::str const& task,
                       pybind11::handle number,
                       TaskClaimState outcome,
                       std::optional<EventId> const& result,
                       std::optional<pybind11::str> const& note)
                    {
                        auto const nativeChronicle = taskClaimText(chronicle);
                        auto const nativeTask = taskClaimText(task);
                        auto const nativeNumber = taskClaimInteger(number, "number");
                        auto const nativeNote = taskClaimNote(note);
                        if(result)
                        {
                            // EventId can contain text encoded with surrogatepass.
                            taskClaimText(decodeFieldText(result->chronicle));
                            taskClaimText(decodeFieldText(result->story));
                        }
                        pybind11::gil_scoped_release release;
                        return self.FinishTaskClaim(nativeChronicle,
                                                    nativeTask,
                                                    nativeNumber,
                                                    outcome,
                                                    result,
                                                    nativeNote);
                    },
                    pybind11::arg("chronicle").noconvert(),
                    pybind11::arg("task").noconvert(),
                    pybind11::arg("number"),
                    pybind11::arg("outcome").noconvert(),
                    pybind11::arg("result").noconvert() = pybind11::none(),
                    pybind11::arg("note").noconvert() = pybind11::none(),
                    "Finish the task claim. None keeps the saved note. An empty string clears it.")
            .def(
                    "ReleaseTaskClaim",
                    [](Client& self, pybind11::str const& chronicle, pybind11::str const& task, pybind11::handle number)
                    {
                        auto const nativeChronicle = taskClaimText(chronicle);
                        auto const nativeTask = taskClaimText(task);
                        auto const nativeNumber = taskClaimInteger(number, "number");
                        pybind11::gil_scoped_release release;
                        return self.ReleaseTaskClaim(nativeChronicle, nativeTask, nativeNumber);
                    },
                    pybind11::arg("chronicle").noconvert(),
                    pybind11::arg("task").noconvert(),
                    pybind11::arg("number"))
            .def(
                    "TakeOverTaskClaim",
                    [](Client& self,
                       pybind11::str const& chronicle,
                       pybind11::str const& task,
                       pybind11::str const& holder,
                       pybind11::handle seconds,
                       pybind11::handle after,
                       pybind11::str const& note,
                       pybind11::str const& requestId)
                    {
                        auto const request = taskClaimRequest(chronicle, task, holder, seconds, note, requestId, after);
                        return holdTaskClaim([&] { return self.TakeOverTaskClaim(request); });
                    },
                    pybind11::arg("chronicle").noconvert(),
                    pybind11::arg("task").noconvert(),
                    pybind11::arg("holder").noconvert(),
                    pybind11::arg("seconds"),
                    pybind11::arg("after"),
                    pybind11::arg("note").noconvert() = "",
                    pybind11::arg("request_id").noconvert() = "",
                    "Take over a task claim. Pass the claim number you expect to be current as after.")
            .def(
                    "ListTaskClaims",
                    [](Client& self,
                       pybind11::str const& chronicle,
                       pybind11::str const& prefix,
                       bool exact,
                       pybind11::handle states,
                       pybind11::str const& after,
                       pybind11::handle limit)
                    {
                        chronolog::TaskClaimQuery query{taskClaimText(chronicle),
                                                        taskClaimText(prefix),
                                                        exact,
                                                        taskClaimStates(states),
                                                        taskClaimText(after)};
                        auto const nativeLimit = taskClaimInteger(limit, "limit");
                        if(nativeLimit > chronolog::kMaxTaskClaimListLimit)
                        {
                            TaskClaimList reply;
                            reply.status = chronolog::CL_ERR_INVALID_ARG;
                            return reply;
                        }
                        query.limit = static_cast<uint32_t>(nativeLimit);
                        pybind11::gil_scoped_release release;
                        return self.ListTaskClaims(query);
                    },
                    pybind11::arg("chronicle").noconvert(),
                    pybind11::arg("prefix").noconvert() = "",
                    pybind11::arg("exact").noconvert() = false,
                    pybind11::arg("states") = pybind11::none(),
                    pybind11::arg("after").noconvert() = "",
                    pybind11::arg("limit") = chronolog::kDefaultTaskClaimListLimit);
}

struct PythonTaskName
{
    std::string name;
    std::vector<std::tuple<std::string, std::string, std::string>> rounded;
};

static std::string taskHelperText(pybind11::handle value, std::string const& field)
{
    try
    {
        return taskClaimText(value);
    }
    catch(pybind11::error_already_set const& error)
    {
        if(!error.matches(PyExc_UnicodeEncodeError))
            throw;
        throw pybind11::value_error(field + " must be valid UTF-8");
    }
}

static std::string taskParameterText(pybind11::handle value, std::string const& field, bool step)
{
    if(PyUnicode_Check(value.ptr()))
        return taskHelperText(value, field);
    if(PyBool_Check(value.ptr()))
    {
        if(step)
            throw pybind11::type_error(field + " must be a number or string");
        return value.ptr() == Py_True ? "true" : "false";
    }
    if(PyFloat_Check(value.ptr()))
    {
        auto number = PyFloat_AS_DOUBLE(value.ptr());
        if(!std::isfinite(number))
            throw pybind11::value_error(field + " must be finite");
        return chronolog::taskNumber(number);
    }
    if(PyIndex_Check(value.ptr()))
    {
        auto number = pybind11::reinterpret_steal<pybind11::object>(PyNumber_Index(value.ptr()));
        if(!number)
        {
            pybind11::error_already_set error;
            if(!error.matches(PyExc_TypeError))
                throw error;
            throw pybind11::type_error(field + " must have an integer __index__ result");
        }
        // PyNumber_Index returns an exact int, with all digits and no custom __str__.
        auto digits = pybind11::reinterpret_steal<pybind11::str>(PyObject_Str(number.ptr()));
        if(!digits)
        {
            pybind11::error_already_set error;
            if(!error.matches(PyExc_ValueError))
                throw error;
            throw pybind11::value_error(field + " has too many digits");
        }
        return taskClaimText(digits);
    }
    throw pybind11::type_error(field + " must be a number or string");
}

static std::map<std::string, std::string>
taskNameFields(std::optional<pybind11::dict> const& values, char const* field, bool step)
{
    std::map<std::string, std::string> fields;
    if(!values)
        return fields;

    // __index__ can change the original dict while we convert a value.
    auto items = pybind11::reinterpret_steal<pybind11::list>(PyDict_Items(values->ptr()));
    if(!items)
        throw pybind11::error_already_set();
    for(auto item: items)
    {
        auto entry = pybind11::reinterpret_borrow<pybind11::tuple>(item);
        auto key = entry[0];
        if(!PyUnicode_Check(key.ptr()))
            throw pybind11::type_error(std::string(field) + " keys must be strings");
        auto text = taskHelperText(key, std::string(field) + " key");
        auto label = pybind11::repr(pybind11::str(text)).cast<std::string>();
        // Two keys of one dict can have the same text only if a str subclass
        // compares or hashes in its own way.
        auto const [inserted, added] = fields.emplace(std::move(text), taskParameterText(entry[1], label, step));
        if(!added)
            throw pybind11::value_error(std::string(field) + " key " + label + " is given more than once");
    }
    return fields;
}

static PythonTaskName pythonTaskName(pybind11::str const& type,
                                     std::optional<pybind11::dict> const& parameters,
                                     std::optional<pybind11::dict> const& steps)
{
    chronolog::TaskNameInput input{taskHelperText(type, "type"),
                                   taskNameFields(parameters, "parameters", false),
                                   taskNameFields(steps, "steps", true)};
    PythonTaskName result;
    std::string why;
    std::vector<chronolog::RoundedParameter> rounded;
    if(chronolog::makeTaskName(input, result.name, &rounded, &why) != chronolog::CL_SUCCESS)
        throw pybind11::value_error("Invalid task name field " +
                                    pybind11::repr(pybind11::str(why)).cast<std::string>());
    result.rounded.reserve(rounded.size());
    for(auto& entry: rounded)
        result.rounded.emplace_back(std::move(entry.key), std::move(entry.asked), std::move(entry.used));
    return result;
}

using chronolog::TaskAnswer;
using chronolog::TaskResult;

namespace chronolog
{
// In this namespace, because it is a friend of TaskClaims.
class PythonTaskClaims
{
public:
    PythonTaskClaims(Client& client, std::string chronicle, TaskClaimsTiming timing)
        : client_(client)
        , helper_(client, std::move(chronicle), timing)
    {}

    // start and confirm touch no StoryHandle and each native call takes its
    // own lifetime guard, so holding handleLifetime across their long
    // retries would block ReleaseStory and Disconnect unnecessarily.
    // While start acquires task.outcomes, Disconnect or ReleaseStory of
    // task.outcomes can answer CL_ERR_OUTCOME_UNCONFIRMED; the client is
    // then still connected and the call should be repeated.
    TaskResult start(StartTask const& input)
    {
        return startInTime(
                [&](Until& mayStartUntil)
                {
                    if(client_.client_id() == 0)
                        return notCalled(input.task, input.request_id, CL_ERR_NO_CONNECTION, disconnected);
                    return helper_.startWithin(input, mayStartUntil);
                });
    }

    TaskResult confirm(std::string const& task, uint64_t number, uint64_t seconds, uint64_t validUntil)
    {
        return startInTime([&](Until& mayStartUntil)
                           { return helper_.confirmWithin(task, number, seconds, validUntil, mayStartUntil); });
    }

    TaskResult finish(FinishTask const& input)
    {
        pybind11::gil_scoped_release release;
        TaskResult result;
        // The outcome write uses a borrowed StoryHandle.
        SharedLifetime lifetime(handleRegistry().handleLifetime, controlBudget());
        if(!lifetime.held())
            result = notCalled(input.task, {}, CL_ERR_DEADLINE_EXCEEDED, "The client is busy ending story handles.");
        else if(client_.client_id() == 0)
            result = notCalled(input.task, {}, CL_ERR_NO_CONNECTION, disconnected);
        else
            return helper_.finish(input);
        result.record_missing = true;
        return result;
    }

private:
    using Until = std::chrono::steady_clock::time_point;
    static constexpr char const* disconnected = "The client is disconnected.";

    // For the calls whose answer can say that work may start. The helper has
    // compared the time, but another thread can keep the GIL until the claim is
    // over. So compare once more with the GIL back, as holdTaskClaim does.
    template <typename Call>
    static TaskResult startInTime(Call const& call)
    {
        auto mayStartUntil = Until::max();
        TaskResult result;
        {
            pybind11::gil_scoped_release release;
            result = call(mayStartUntil);
        }
        if(std::chrono::steady_clock::now() < mayStartUntil)
            return result;
        // The same answers as those of chronolog-claim.
        if(result.answer == TaskAnswer::StartUnconfirmed)
            // It keeps the status of the question that got no answer.
            result.reason = "Too little time was left on the task claim to start without an answer.";
        else
        {
            result.status = CL_ERR_TASK_CLAIM_LOST;
            result.reason = "The time of the task claim was over before this answer.";
            // No time is left on it.
            if(result.claim)
                result.now = std::max(result.now, result.claim->until);
        }
        result.answer = TaskAnswer::Unknown;
        return result;
    }

    static TaskResult notCalled(std::string const& task, std::string const& requestId, int status, char const* reason)
    {
        TaskResult result;
        result.task = task;
        result.request_id = requestId;
        result.status = status;
        result.reason = reason;
        return result;
    }

    Client& client_;
    TaskClaims helper_;
};
} // namespace chronolog

using chronolog::PythonTaskClaims;

static std::chrono::milliseconds taskHelperMilliseconds(pybind11::handle value, char const* name)
{
    auto count = taskClaimInteger(value, name);
    if(count > static_cast<uint64_t>(std::chrono::milliseconds::max().count()))
        throw pybind11::type_error(std::string(name) + " is too large");
    return std::chrono::milliseconds(count);
}

static void BindTaskHelper(pybind11::module& m)
{
    using pybind11::arg;

    pybind11::class_<PythonTaskName>(m, "TaskName")
            .def_readonly("name", &PythonTaskName::name)
            .def_readonly("rounded", &PythonTaskName::rounded)
            .def("__repr__",
                 [](PythonTaskName const& value) {
                     return pybind11::str("TaskName(name={!r}, rounded={!r})")
                             .format(taskClaimReprText(value.name), value.rounded);
                 });
    m.def("task_name",
          pythonTaskName,
          arg("type").noconvert(),
          arg("parameters").noconvert() = pybind11::none(),
          arg("steps").noconvert() = pybind11::none());

    pybind11::enum_<TaskAnswer>(m, "TaskAnswer")
            .value("Start", TaskAnswer::Start)
            .value("StartUnconfirmed", TaskAnswer::StartUnconfirmed)
            .value("AlreadyYours", TaskAnswer::AlreadyYours)
            .value("Held", TaskAnswer::Held)
            .value("Done", TaskAnswer::Done)
            .value("FailedBefore", TaskAnswer::FailedBefore)
            .value("Lost", TaskAnswer::Lost)
            .value("Unknown", TaskAnswer::Unknown)
            .value("Refused", TaskAnswer::Refused);
    pybind11::class_<TaskResult>(m, "TaskResult")
            .def_readonly("answer", &TaskResult::answer)
            .def_readonly("status", &TaskResult::status)
            .def_readonly("task", &TaskResult::task)
            .def_readonly("request_id", &TaskResult::request_id)
            .def_readonly("reason", &TaskResult::reason)
            .def_readonly("now", &TaskResult::now)
            .def_readonly("claim", &TaskResult::claim)
            .def_readonly("previous", &TaskResult::previous)
            .def_readonly("outcome_record", &TaskResult::outcome_record)
            .def_readonly("record_missing", &TaskResult::record_missing)
            .def("__repr__",
                 [](TaskResult const& result)
                 {
                     pybind11::object record = pybind11::none();
                     if(result.outcome_record)
                         record = eventIdRepr(*result.outcome_record, taskClaimReprText);
                     return pybind11::str("TaskResult(answer={!s}, status={}, task={!r}, request_id={!r}, "
                                          "reason={!r}, now={}, claim={!r}, previous={!r}, "
                                          "outcome_record={!s}, record_missing={})")
                             .format(result.answer,
                                     result.status,
                                     taskClaimReprText(result.task),
                                     taskClaimReprText(result.request_id),
                                     taskClaimReprText(result.reason),
                                     result.now,
                                     result.claim,
                                     result.previous,
                                     record,
                                     result.record_missing);
                 });

    pybind11::class_<PythonTaskClaims>(m, "TaskClaims")
            .def(pybind11::init(
                         [](Client& client,
                            pybind11::str const& chronicle,
                            pybind11::handle ask_for_ms,
                            pybind11::handle look_up_for_ms)
                         {
                             chronolog::TaskClaimsTiming timing;
                             timing.ask_for = taskHelperMilliseconds(ask_for_ms, "ask_for_ms");
                             timing.look_up_for = taskHelperMilliseconds(look_up_for_ms, "look_up_for_ms");
                             return PythonTaskClaims(client, taskHelperText(chronicle, "chronicle"), timing);
                         }),
                 arg("client"),
                 arg("chronicle").noconvert(),
                 arg("ask_for_ms") = 60000,
                 arg("look_up_for_ms") = 30000,
                 pybind11::keep_alive<1, 2>())
            .def(
                    "start",
                    [](PythonTaskClaims& self,
                       pybind11::str const& task,
                       pybind11::str const& holder,
                       pybind11::handle seconds,
                       pybind11::str const& note,
                       pybind11::str const& request_id,
                       pybind11::handle after,
                       bool look_up)
                    {
                        chronolog::StartTask input{taskHelperText(task, "task"),
                                                   taskHelperText(holder, "holder"),
                                                   taskClaimInteger(seconds, "seconds"),
                                                   taskHelperText(note, "note"),
                                                   taskHelperText(request_id, "request_id"),
                                                   taskClaimInteger(after, "after"),
                                                   look_up};
                        return self.start(input);
                    },
                    arg("task").noconvert(),
                    arg("holder").noconvert(),
                    arg("seconds") = 600,
                    arg("note").noconvert() = "",
                    arg("request_id").noconvert() = "",
                    arg("after") = 0,
                    arg("look_up").noconvert() = true)
            .def(
                    "confirm",
                    [](PythonTaskClaims& self,
                       pybind11::str const& task,
                       pybind11::handle number,
                       pybind11::handle seconds,
                       pybind11::handle valid_until)
                    {
                        auto name = taskHelperText(task, "task");
                        auto claimNumber = taskClaimInteger(number, "number");
                        auto duration = taskClaimInteger(seconds, "seconds");
                        auto until = taskClaimInteger(valid_until, "valid_until");
                        return self.confirm(name, claimNumber, duration, until);
                    },
                    arg("task").noconvert(),
                    arg("number"),
                    arg("seconds"),
                    arg("valid_until"))
            .def(
                    "finish",
                    [](PythonTaskClaims& self,
                       pybind11::str const& task,
                       pybind11::handle number,
                       TaskClaimState outcome,
                       std::optional<EventId> const& result,
                       pybind11::str const& text,
                       pybind11::str const& error_type)
                    {
                        if(result)
                        {
                            taskHelperText(decodeFieldText(result->chronicle), "result chronicle");
                            taskHelperText(decodeFieldText(result->story), "result story");
                        }
                        chronolog::FinishTask input{taskHelperText(task, "task"),
                                                    taskClaimInteger(number, "number"),
                                                    outcome,
                                                    result,
                                                    taskHelperText(text, "text"),
                                                    taskHelperText(error_type, "error_type")};
                        return self.finish(input);
                    },
                    arg("task").noconvert(),
                    arg("number"),
                    arg("outcome").noconvert(),
                    arg("result").noconvert() = pybind11::none(),
                    arg("text").noconvert() = "",
                    arg("error_type").noconvert() = "");
}

// Client.AcquireStory and Client.AcquireExistingStory: `acquire` is the native
// call and `name` its Python name.
using NativeAcquire = std::pair<int, StoryHandle*> (Client::*)(std::string const&, std::string const&);
static auto acquireCall(char const* name, NativeAcquire acquire)
{
    return [name, acquire](std::shared_ptr<Client> const& self,
                           std::string const& chronicle_name,
                           std::string const& story_name)
    {
        // pybind passes None as a null holder here; a Client&
        // method rejects it during argument conversion instead.
        if(!self)
            throw pybind11::type_error(std::string(name) + ": self must be a Client, not None");
        // handleLifetime is held shared until the pointer is
        // tracked, so no release can free it before then. The
        // Python object is built from the tracked handle and
        // never reads the native pointer.
        std::pair<int, StoryHandle*> result{CL_ERR_UNKNOWN, nullptr};
        std::unique_ptr<AcquiredStoryHandle> acquired;
        {
            pybind11::gil_scoped_release release;
            SharedLifetime lock(handleRegistry().handleLifetime, controlBudget());
            if(!lock.held())
                result.first = CL_ERR_DEADLINE_EXCEEDED;
            else
                result = (self.get()->*acquire)(chronicle_name, story_name);
            if(result.second)
                acquired = std::make_unique<AcquiredStoryHandle>(
                        self,
                        handleRegistry().track(result.second, chronicle_name, story_name));
        }
        pybind11::object handle = pybind11::none();
        if(acquired)
            handle = pybind11::cast(std::move(acquired));
        return pybind11::make_tuple(result.first, std::move(handle));
    };
}

void BindChronologClient(pybind11::module& m)
{
    // Held by shared_ptr so a handle from AcquireStory can keep the Client,
    // and with it the native context, alive.
    auto client = pybind11::class_<Client, std::shared_ptr<Client>>(m, "Client");
    client.def(pybind11::init<const ClientPortalServiceConf&>())
            .def(pybind11::init<const ClientPortalServiceConf&, const ClientQueryServiceConf&>())
            .def("client_id",
                 &Client::client_id,
                 "Return this client's packed ID, the value stored on its events. "
                 "Returns 0 before the first successful Connect() and after Disconnect() succeeds. "
                 "Each successful Connect() sets the ID for that connection.")
            // Each call below waits on a visor or player RPC. The GIL is
            // released only around that C++ call. pybind builds the Python
            // return value (status int, name list, or StoryHandle wrapper)
            // after the scoped release has reacquired it.
            .def("Connect",
                 [](Client& self)
                 {
                     int status;
                     {
                         pybind11::gil_scoped_release release;
                         status = self.Connect();
                     }
                     return status;
                 })
            .def("Disconnect",
                 [](Client& self)
                 {
                     int status;
                     {
                         pybind11::gil_scoped_release release;
                         ExclusiveLifetime lock(handleRegistry().handleLifetime, controlBudget());
                         if(!lock.held())
                             return static_cast<int>(CL_ERR_DEADLINE_EXCEEDED);
                         status = self.Disconnect();
                         if(mayHaveEndedHandles(status))
                             handleRegistry().end(nullptr, nullptr);
                     }
                     return status;
                 })
            .def("CreateChronicle",
                 [](Client& self, std::string const& chronicle_name)
                 {
                     int status;
                     {
                         pybind11::gil_scoped_release release;
                         status = self.CreateChronicle(chronicle_name);
                     }
                     return status;
                 })
            .def("DestroyChronicle",
                 [](Client& self, std::string const& chronicle_name)
                 {
                     int status;
                     {
                         pybind11::gil_scoped_release release;
                         status = self.DestroyChronicle(chronicle_name);
                     }
                     return status;
                 })
            .def("AcquireStory", acquireCall("AcquireStory", &Client::AcquireStory))
            // For a story that must exist: (CL_ERR_NOT_EXIST, None) and nothing
            // created when it, or its chronicle, does not.
            .def("AcquireExistingStory", acquireCall("AcquireExistingStory", &Client::AcquireExistingStory))
            .def(
                    "ReleaseStory",
                    [](Client& self, std::string const& chronicle_name, std::string const& story_name)
                    {
                        int status;
                        {
                            pybind11::gil_scoped_release release;
                            ExclusiveLifetime lock(handleRegistry().handleLifetime, controlBudget());
                            if(!lock.held())
                                return static_cast<int>(CL_ERR_DEADLINE_EXCEEDED);
                            status = self.ReleaseStory(chronicle_name, story_name);
                            if(mayHaveEndedHandles(status))
                                handleRegistry().end(&chronicle_name, &story_name);
                        }
                        return status;
                    },
                    pybind11::arg("chronicle_name"),
                    pybind11::arg("story_name"))
            .def(
                    "DestroyStory",
                    [](Client& self, std::string const& chronicle_name, std::string const& story_name)
                    {
                        int status;
                        {
                            pybind11::gil_scoped_release release;
                            ExclusiveLifetime lock(handleRegistry().handleLifetime, controlBudget());
                            if(!lock.held())
                                return static_cast<int>(CL_ERR_DEADLINE_EXCEEDED);
                            status = self.DestroyStory(chronicle_name, story_name);
                        }
                        return status;
                    },
                    pybind11::arg("chronicle_name"),
                    pybind11::arg("story_name"))
            .def("ShowChronicles",
                 [](Client& self)
                 {
                     std::pair<int, std::vector<std::string>> result;
                     {
                         pybind11::gil_scoped_release release;
                         result = self.ShowChronicles();
                     }
                     return result;
                 })
            .def(
                    "ShowStories",
                    [](Client& self, std::string const& chronicle_name)
                    {
                        std::pair<int, std::vector<std::string>> result;
                        {
                            pybind11::gil_scoped_release release;
                            result = self.ShowStories(chronicle_name);
                        }
                        return result;
                    },
                    pybind11::arg("chronicle_name"))
            .def(
                    "ReplayStory",
                    [](Client& self,
                       std::string const& chronicle,
                       std::string const& story,
                       uint64_t start,
                       uint64_t end,
                       std::vector<chronolog::Event>& event_series,
                       pybind11::handle predicate)
                    {
                        auto const nativePredicate = pythonEventPredicate(predicate);
                        // ClientQueryService::replay assigns the caller's vector
                        // only for CL_SUCCESS and CL_ERR_PARTIAL_RESULT. A timeout
                        // and every other status leave it untouched. Stage into a
                        // native vector while the GIL is released, then publish
                        // only those two statuses.
                        std::vector<chronolog::Event> staged;
                        int status;
                        {
                            pybind11::gil_scoped_release release;
                            status = self.ReplayStory(chronicle, story, start, end, nativePredicate, staged);
                        }
                        if(status == CL_SUCCESS || status == CL_ERR_PARTIAL_RESULT)
                            event_series.swap(staged);
                        return status;
                    },
                    pybind11::arg("chronicle"),
                    pybind11::arg("story"),
                    pybind11::arg("start"),
                    pybind11::arg("end"),
                    pybind11::arg("event_series"),
                    pybind11::arg("predicate") = pybind11::none(),
                    predicateDoc)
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
                       uint64_t end,
                       pybind11::handle predicate)
                    {
                        auto const nativePredicate = pythonEventPredicate(predicate);
                        std::vector<chronolog::Event> events;
                        chronolog::ReplayInfo info;
                        int status;
                        {
                            pybind11::gil_scoped_release release;
                            status = self.ReplayStory(chronicle, story, start, end, nativePredicate, events, info);
                        }
                        return std::make_tuple(status,
                                               std::move(events),
                                               info.complete_through,
                                               pythonHoldingBack(info.holding_back));
                    },
                    pybind11::arg("chronicle"),
                    pybind11::arg("story"),
                    pybind11::arg("start"),
                    pybind11::arg("end"),
                    pybind11::arg("predicate") = pybind11::none(),
                    predicateDoc)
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
                       std::size_t max_events,
                       pybind11::handle predicate) -> std::tuple<int, std::vector<chronolog::Event>, BoundTailInfo>
                    {
                        auto const nativePredicate = pythonEventPredicate(predicate);
                        std::vector<chronolog::Event> events;
                        chronolog::TailInfo info;
                        int status;
                        {
                            pybind11::gil_scoped_release release;
                            status = self.TailStory(chronicle,
                                                    story,
                                                    position,
                                                    max_events,
                                                    nativePredicate,
                                                    events,
                                                    info);
                        }
                        BoundTailInfo bound;
                        bound.status = info.status;
                        bound.next = info.next;
                        bound.frontier = info.frontier;
                        bound.holding_back = pythonHoldingBack(info.holding_back);
                        return {status, std::move(events), std::move(bound)};
                    },
                    pybind11::arg("chronicle"),
                    pybind11::arg("story"),
                    pybind11::arg("position"),
                    pybind11::arg("max_events"),
                    pybind11::arg("predicate") = pybind11::none(),
                    (std::string("An empty batch with a later next position means the read can continue there.\n\n") +
                     predicateDoc)
                            .c_str())
            .def(
                    "FindLinksTo",
                    [](Client& self,
                       std::string const& chronicle,
                       std::string const& story,
                       pybind11::handle targets,
                       pybind11::handle type,
                       uint64_t start,
                       uint64_t end)
                    {
                        std::vector<EventId> nativeTargets;
                        if(pybind11::isinstance<EventId>(targets))
                            singlePredicateItem("targets", "EventId", "EventId");
                        for(auto item: predicateItems(targets, "targets", "EventId"))
                        {
                            if(!pybind11::isinstance<EventId>(item))
                                throw pybind11::type_error("targets items must be EventId, not " +
                                                           pythonTypeName(item));
                            nativeTargets.push_back(item.cast<EventId const&>());
                        }
                        auto const nativeType = predicateText(type, "type");
                        std::vector<FoundLink> found;
                        chronolog::ReplayInfo info;
                        int status;
                        {
                            pybind11::gil_scoped_release release;
                            status = self.FindLinksTo(chronicle,
                                                      story,
                                                      nativeTargets,
                                                      nativeType,
                                                      start,
                                                      end,
                                                      found,
                                                      info);
                        }
                        return std::make_tuple(status,
                                               std::move(found),
                                               info.complete_through,
                                               pythonHoldingBack(info.holding_back));
                    },
                    pybind11::arg("chronicle"),
                    pybind11::arg("story"),
                    pybind11::arg("targets"),
                    pybind11::arg("type"),
                    pybind11::arg("start"),
                    pybind11::arg("end"),
                    "Find links of type (str) to targets (an iterable of EventId). start and end limit the time of "
                    "the event that carries the link. Target times can fall outside this range.\n"
                    "This client must acquire the story before reading. Otherwise the read returns "
                    "CL_ERR_NOT_ACQUIRED.\n"
                    "An empty type returns CL_ERR_INVALID_ARG. With a valid type, empty targets returns CL_SUCCESS, "
                    "no links and complete_through 0 without reading.\n"
                    "Returns (status, list of FoundLink, complete_through, holding_back).");
    BindTaskClaimCalls(client);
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
                std::int64_t poll_interval_ms,
                EventPredicate predicate)
        : tail_(client,
                std::move(chronicle),
                std::move(story),
                position,
                max_events,
                std::chrono::milliseconds(poll_interval_ms),
                std::move(predicate))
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
                            std::int64_t poll_interval_ms,
                            pybind11::handle predicate)
                         {
                             return std::make_unique<PyStoryTail>(client,
                                                                  chronicle,
                                                                  story,
                                                                  position,
                                                                  max_events,
                                                                  poll_interval_ms,
                                                                  pythonEventPredicate(predicate));
                         }),
                 pybind11::arg("client"),
                 pybind11::arg("chronicle"),
                 pybind11::arg("story"),
                 pybind11::arg("position") = TailPosition::FromStart(),
                 pybind11::arg("max_events") = std::size_t{4096},
                 pybind11::arg("poll_interval_ms") = std::int64_t{1000},
                 pybind11::arg("predicate") = pybind11::none(),
                 (std::string(predicateDoc) + "\nStoryTail reports read status from next().").c_str(),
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
    BindAppendResult(m);
    BindEventLink(m);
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
    BindTaskClaimTypes(m);
    BindChronologClient(m);
    BindTaskHelper(m);
    // After Client: the constructor keeps that Client alive.
    BindStoryTail(m);
}
