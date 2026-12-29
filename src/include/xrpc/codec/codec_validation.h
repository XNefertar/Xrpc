#pragma once

#include <cstdint>

#include "xrpc/codec/xrpc_codec.h"

namespace xrpc {

inline bool IsValidMessageType(uint8_t type) {
    return type == static_cast<uint8_t>(MessageType::kRequest) ||
           type == static_cast<uint8_t>(MessageType::kResponse) ||
           type == static_cast<uint8_t>(MessageType::kOneway);
}

inline bool IsValidStreamType(uint8_t type) {
    return type == static_cast<uint8_t>(StreamType::kUnary) ||
           type == static_cast<uint8_t>(StreamType::kClientStream) ||
           type == static_cast<uint8_t>(StreamType::kServerStream) ||
           type == static_cast<uint8_t>(StreamType::kBidiStream);
}

inline bool IsValidContentType(int32_t type) {
    return type == static_cast<int32_t>(ContentType::kProtobuf) ||
           type == static_cast<int32_t>(ContentType::kJson) ||
           type == static_cast<int32_t>(ContentType::kFlatBuffers);
}

inline bool IsValidContentEncoding(int32_t encoding) {
    return encoding == static_cast<int32_t>(ContentEncoding::kNone) ||
           encoding == static_cast<int32_t>(ContentEncoding::kGzip) ||
           encoding == static_cast<int32_t>(ContentEncoding::kSnappy) ||
           encoding == static_cast<int32_t>(ContentEncoding::kLZ4);
}

struct FixedHeaderValidation {
    bool ok = false;
    int codec_error = kCodecParseError;
};

// Shared by client and server decoders so both sides enforce identical rules.
inline FixedHeaderValidation ValidateFixedHeader(const FixedHeader& fh,
                                                  bool expect_request_side) {
    FixedHeaderValidation result;
    if (!fh.IsValid()) {
        result.codec_error = kCodecInvalidMagic;
        return result;
    }
    if (fh.total_size < kFixedHeaderSize || fh.total_size > kMaxFrameSize) {
        result.codec_error = kCodecOversized;
        return result;
    }
    if (fh.header_size > fh.total_size - kFixedHeaderSize) {
        result.codec_error = kCodecParseError;
        return result;
    }
    if (fh.reserved != 0) {
        result.codec_error = kCodecParseError;
        return result;
    }
    if (!IsValidMessageType(fh.type) || !IsValidStreamType(fh.stream_type)) {
        result.codec_error = kCodecParseError;
        return result;
    }
    if (expect_request_side) {
        if (fh.type == static_cast<uint8_t>(MessageType::kResponse)) {
            result.codec_error = kCodecParseError;
            return result;
        }
    } else {
        if (fh.type != static_cast<uint8_t>(MessageType::kResponse)) {
            result.codec_error = kCodecParseError;
            return result;
        }
    }
    result.ok = true;
    result.codec_error = kCodecOk;
    return result;
}

}  // namespace xrpc
