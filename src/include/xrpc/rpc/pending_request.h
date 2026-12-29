#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <string>

#include "xrpc/codec/connection_ptr.h"
#include "xrpc/codec/protocol_message.h"
#include "xrpc/rpc/status.h"

enum class RequestState : int {
    kCreated = 0,
    kDispatched,
    kCompleted,
    kTimedOut,
    kCancelled,
    kFailed,
};

const char* RequestStateName(RequestState state);

struct RpcReply {
    RpcStatus status;
    uint64_t request_id = 0;
    int32_t ret_code = 0;
    std::string body;
};

using RpcReplyCallback = std::function<void(const RpcReply&)>;

// One logical RPC call. State transitions are atomic so timeout, response,
// cancellation and connection-close races can complete a request only once.
class PendingRequest {
 public:
    using TimePoint = std::chrono::steady_clock::time_point;

    PendingRequest(uint64_t request_id, TimePoint deadline,
                   RpcReplyCallback callback);

    uint64_t request_id() const { return request_id_; }
    TimePoint deadline() const { return deadline_; }
    RequestState state() const;

    // CREATED -> DISPATCHED. Returns false if already dispatched/cancelled.
    bool TryDispatch();

    // Terminal transition from CREATED or DISPATCHED. Invokes completion
    // callback exactly once when the transition succeeds.
    bool Complete(RequestState terminal_state, RpcReply reply);

    // Request metadata, populated before submission and read by the I/O loop.
    ProtocolMessage request_message;
    ClientContext context;

 private:
    uint64_t request_id_;
    TimePoint deadline_;
    std::atomic<int> state_;
    RpcReplyCallback callback_;
};
