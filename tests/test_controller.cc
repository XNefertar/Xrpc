#include <cassert>
#include <iostream>

#include "xrpc/rpc/controller.h"
#include "xrpc/rpc/error_code.h"

namespace {

class CountingClosure : public google::protobuf::Closure {
 public:
  void Run() override { ++runs; }
  int runs = 0;
};

}  // namespace

int main() {
  Controller c;
  assert(!c.Failed());
  c.SetFailed("boom");
  assert(c.Failed());
  assert(c.ErrorText() == "boom");
  c.Reset();
  assert(!c.Failed());
  assert(c.ErrorText().empty());

  CountingClosure cb;
  c.NotifyOnCancel(&cb);
  assert(cb.runs == 0);
  c.StartCancel();
  assert(c.IsCanceled());
  assert(cb.runs == 1);
  c.StartCancel();
  assert(cb.runs == 1);

  Controller c2;
  CountingClosure cb2;
  c2.StartCancel();
  c2.NotifyOnCancel(&cb2);
  assert(cb2.runs == 1);
  assert(RpcErrorCodeName(RpcErrorCode::kDeadlineExceeded) ==
         std::string("DEADLINE_EXCEEDED"));
  std::cout << "test_controller passed" << std::endl;
  return 0;
}
