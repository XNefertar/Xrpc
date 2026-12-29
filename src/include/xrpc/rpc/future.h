#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>

#include "xrpc/rpc/status.h"

template <typename T>
struct FutureState {
    mutable std::mutex mutex;
    mutable std::condition_variable cv;
    bool ready = false;
    RpcStatus status;
    std::optional<T> value;
    std::function<void(const RpcStatus&, const T&)> then_callback;
    std::function<void()> cancel_callback;
    bool cancel_called = false;
    uint64_t request_id = 0;
};

template <typename T>
class Future {
 public:
    Future() = default;
    explicit Future(std::shared_ptr<FutureState<T>> state)
        : state_(std::move(state)) {}

    bool Valid() const { return state_ != nullptr; }

    bool IsReady() const {
        if (!state_) return false;
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->ready;
    }

    void Wait() const {
        if (!state_) return;
        std::unique_lock<std::mutex> lock(state_->mutex);
        state_->cv.wait(lock, [this] { return state_->ready; });
    }

    bool WaitFor(std::chrono::milliseconds timeout) const {
        if (!state_) return false;
        std::unique_lock<std::mutex> lock(state_->mutex);
        return state_->cv.wait_for(lock, timeout, [this] { return state_->ready; });
    }

    RpcStatus Status() const {
        if (!state_) {
            return RpcStatus::Error(RpcErrorCode::kInternalError, "invalid future");
        }
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->status;
    }

    T Get(RpcStatus* status = nullptr) const {
        if (!state_) {
            if (status) {
                *status = RpcStatus::Error(RpcErrorCode::kInternalError,
                                           "invalid future");
            }
            return T{};
        }
        Wait();
        std::lock_guard<std::mutex> lock(state_->mutex);
        if (status) *status = state_->status;
        if (!state_->value.has_value()) return T{};
        return *state_->value;
    }

    void Then(std::function<void(const RpcStatus&, const T&)> callback) {
        if (!state_ || !callback) return;
        std::function<void(const RpcStatus&, const T&)> ready_callback;
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            if (!state_->ready) {
                state_->then_callback = std::move(callback);
                return;
            }
            ready_callback = std::move(callback);
        }
        RpcStatus status_copy;
        T value_copy{};
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            status_copy = state_->status;
            if (state_->value.has_value()) value_copy = *state_->value;
        }
        ready_callback(status_copy, value_copy);
    }

    void SetCancelCallback(std::function<void()> callback) {
        if (!state_ || !callback) return;
        bool invoke_now = false;
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            if (state_->ready) return;
            if (state_->cancel_called) {
                invoke_now = true;
            } else {
                state_->cancel_callback = std::move(callback);
            }
        }
        if (invoke_now) callback();
    }

    void Cancel() {
        if (!state_) return;
        std::function<void()> callback;
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            if (state_->cancel_called || state_->ready) return;
            state_->cancel_called = true;
            callback = std::move(state_->cancel_callback);
        }
        if (callback) callback();
    }

    void SetRequestId(uint64_t request_id) {
        if (!state_) return;
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->request_id = request_id;
    }

    uint64_t RequestId() const {
        if (!state_) return 0;
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->request_id;
    }

 private:
    std::shared_ptr<FutureState<T>> state_;
};

template <typename T>
class Promise {
 public:
    Promise() : state_(std::make_shared<FutureState<T>>()) {}

    Future<T> GetFuture() { return Future<T>(state_); }

    void SetValue(T value) {
        auto state = state_;
        std::function<void(const RpcStatus&, const T&)> callback;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            if (state->ready) return;
            state->value = std::move(value);
            state->status = RpcStatus::Ok();
            state->ready = true;
            callback = std::move(state->then_callback);
            state->cv.notify_all();
        }
        if (callback) {
            callback(state->status, *state->value);
        }
    }

    void SetError(RpcStatus status) {
        auto state = state_;
        std::function<void(const RpcStatus&, const T&)> callback;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            if (state->ready) return;
            state->status = std::move(status);
            state->value.reset();
            state->ready = true;
            callback = std::move(state->then_callback);
            state->cv.notify_all();
        }
        if (callback) {
            const T empty{};
            callback(state->status, empty);
        }
    }

 private:
    std::shared_ptr<FutureState<T>> state_;
};
