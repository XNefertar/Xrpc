#include <atomic>
#include <chrono>
#include <iostream>

#include "xrpc/rpc/pending_request.h"

namespace {
void Check(bool condition, const char* message) {
  if (!condition) {
    std::cerr << "CHECK FAILED: " << message << std::endl;
    std::abort();
  }
}
}  // namespace

int main() {
  auto deadline = std::chrono::steady_clock::now() +
                  std::chrono::milliseconds(500);
  std::atomic<int> calls{0};
  PendingRequest request(11, deadline, [&](const RpcReply& reply) {
    calls.fetch_add(1);
    Check(reply.request_id == 11, "reply id");
  });
  Check(request.state() == RequestState::kCreated, "created");
  Check(RequestStateName(RequestState::kDispatched) ==
            std::string("DISPATCHED"),
        "state name");

  Check(request.TryDispatch(), "created -> dispatched");
  Check(!request.TryDispatch(), "cannot dispatch twice");
  Check(request.state() == RequestState::kDispatched, "dispatched");

  RpcReply reply;
  reply.request_id = 11;
  reply.status = RpcStatus::Ok();
  Check(request.Complete(RequestState::kCompleted, reply), "complete once");
  Check(!request.Complete(RequestState::kTimedOut, reply),
        "cannot complete terminal request");
  Check(calls.load() == 1, "callback exactly once");
  Check(request.state() == RequestState::kCompleted, "completed");

  std::atomic<int> calls2{0};
  PendingRequest request2(12, deadline, [&](const RpcReply&) {
    calls2.fetch_add(1);
  });
  RpcReply timeout_reply;
  timeout_reply.request_id = 12;
  timeout_reply.status =
      RpcStatus::Error(RpcErrorCode::kDeadlineExceeded, "timeout");
  Check(request2.Complete(RequestState::kTimedOut, timeout_reply),
        "timeout from created");
  Check(!request2.Complete(RequestState::kCompleted, reply),
        "late response ignored");
  Check(calls2.load() == 1, "timeout callback once");

  PendingRequest request3(13, deadline, [&](const RpcReply&) {});
  Check(!request3.Complete(RequestState::kCreated, reply),
        "non-terminal completion rejected");

  std::cout << "test_pending_request passed" << std::endl;
  return 0;
}
