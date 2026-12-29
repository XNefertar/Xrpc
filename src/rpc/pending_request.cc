#include "xrpc/rpc/pending_request.h"

const char* RequestStateName(RequestState state) {
    switch (state) {
        case RequestState::kCreated: return "CREATED";
        case RequestState::kDispatched: return "DISPATCHED";
        case RequestState::kCompleted: return "COMPLETED";
        case RequestState::kTimedOut: return "TIMED_OUT";
        case RequestState::kCancelled: return "CANCELLED";
        case RequestState::kFailed: return "FAILED";
    }
    return "UNKNOWN";
}

PendingRequest::PendingRequest(uint64_t request_id, TimePoint deadline,
                               RpcReplyCallback callback)
    : request_id_(request_id),
      deadline_(deadline),
      state_(static_cast<int>(RequestState::kCreated)),
      callback_(std::move(callback)) {}

RequestState PendingRequest::state() const {
    return static_cast<RequestState>(state_.load(std::memory_order_acquire));
}

bool PendingRequest::TryDispatch() {
    int expected = static_cast<int>(RequestState::kCreated);
    return state_.compare_exchange_strong(expected,
                                          static_cast<int>(RequestState::kDispatched),
                                          std::memory_order_acq_rel);
}

bool PendingRequest::Complete(RequestState terminal_state, RpcReply reply) {
    if (terminal_state != RequestState::kCompleted &&
        terminal_state != RequestState::kTimedOut &&
        terminal_state != RequestState::kCancelled &&
        terminal_state != RequestState::kFailed) {
        return false;
    }
    while (true) {
        int current = state_.load(std::memory_order_acquire);
        if (current != static_cast<int>(RequestState::kCreated) &&
            current != static_cast<int>(RequestState::kDispatched)) {
            return false;
        }
        int desired = static_cast<int>(terminal_state);
        if (state_.compare_exchange_weak(current, desired,
                                         std::memory_order_acq_rel)) {
            if (callback_) callback_(reply);
            return true;
        }
    }
}
