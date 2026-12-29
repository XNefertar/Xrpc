#pragma once

#include <cstdint>
#include <string>

// Framework-level error codes carried by XRpc ResponseProtocol::ret_code.
// Zero is success; all other values are framework errors, not business errors.
enum class RpcErrorCode : int32_t {
    kOk = 0,
    kInvalidFrame = 1,
    kServiceNotFound = 2,
    kMethodNotFound = 3,
    kDeserializeFailed = 4,
    kSerializeFailed = 5,
    kDeadlineExceeded = 6,
    kCancelled = 7,
    kServerOverloaded = 8,
    kInternalError = 9,
    kConnectionClosed = 10,
    kProtocolError = 11,
};

inline const char* RpcErrorCodeName(RpcErrorCode code) {
    switch (code) {
        case RpcErrorCode::kOk: return "OK";
        case RpcErrorCode::kInvalidFrame: return "INVALID_FRAME";
        case RpcErrorCode::kServiceNotFound: return "SERVICE_NOT_FOUND";
        case RpcErrorCode::kMethodNotFound: return "METHOD_NOT_FOUND";
        case RpcErrorCode::kDeserializeFailed: return "DESERIALIZE_FAILED";
        case RpcErrorCode::kSerializeFailed: return "SERIALIZE_FAILED";
        case RpcErrorCode::kDeadlineExceeded: return "DEADLINE_EXCEEDED";
        case RpcErrorCode::kCancelled: return "CANCELLED";
        case RpcErrorCode::kServerOverloaded: return "SERVER_OVERLOADED";
        case RpcErrorCode::kInternalError: return "INTERNAL_ERROR";
        case RpcErrorCode::kConnectionClosed: return "CONNECTION_CLOSED";
        case RpcErrorCode::kProtocolError: return "PROTOCOL_ERROR";
    }
    return "UNKNOWN_ERROR";
}

inline std::string RpcErrorToString(RpcErrorCode code) {
    return std::string(RpcErrorCodeName(code));
}
