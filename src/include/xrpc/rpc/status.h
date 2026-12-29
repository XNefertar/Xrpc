#pragma once

#include <string>
#include <utility>

#include "xrpc/rpc/error_code.h"

// Framework-level RPC status used by Future/Promise and PendingRequest.
struct RpcStatus {
    RpcErrorCode code = RpcErrorCode::kOk;
    std::string message;

    bool ok() const { return code == RpcErrorCode::kOk; }

    static RpcStatus Ok() { return RpcStatus{}; }

    static RpcStatus Error(RpcErrorCode error_code, std::string error_message = "") {
        RpcStatus status;
        status.code = error_code;
        status.message = std::move(error_message);
        return status;
    }
};
