#pragma once

#include <arpa/inet.h>

#include <cstdint>

#include "xrpc/codec/noncontiguous_buffer.h"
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

inline int PeekFixedHeader(const NoncontiguousBuffer& in, FixedHeader& fh) {
    if (in.ReadableBytes() < kFixedHeaderSize) {
        return kCodecIncomplete;
    }
    uint16_t buf16 = 0;
    uint32_t buf32 = 0;
    if (in.Peek(&buf16, 2, 0) != 2) return kCodecIncomplete;
    fh.magic = ntohs(buf16);
    if (in.Peek(&fh.type, 1, 2) != 1) return kCodecIncomplete;
    if (in.Peek(&fh.stream_type, 1, 3) != 1) return kCodecIncomplete;
    if (in.Peek(&buf32, 4, 4) != 4) return kCodecIncomplete;
    fh.total_size = ntohl(buf32);
    if (in.Peek(&buf16, 2, 8) != 2) return kCodecIncomplete;
    fh.header_size = ntohs(buf16);
    if (in.Peek(&buf32, 4, 10) != 4) return kCodecIncomplete;
    fh.stream_id = ntohl(buf32);
    if (in.Peek(&fh.reserved, 2, 14) != 2) return kCodecIncomplete;
    return kCodecOk;
}

// Returns >0 complete frame size, 0 incomplete, <0 codec error.
// Shared by the async client and synchronous client framing paths.
inline int ClientFrameSize(bool use_xrpc, const NoncontiguousBuffer& in) {
    if (use_xrpc) {
        if (in.ReadableBytes() < kFixedHeaderSize) return 0;
        FixedHeader fh;
        if (PeekFixedHeader(in, fh) != kCodecOk) return 0;
        auto validation = ValidateFixedHeader(fh, false);
        if (!validation.ok) return validation.codec_error;
        if (in.ReadableBytes() < static_cast<size_t>(fh.total_size)) return 0;
        return static_cast<int>(fh.total_size);
    }
    if (in.ReadableBytes() < 4) return 0;
    uint32_t total_len_be = 0;
    if (in.Peek(&total_len_be, 4) != 4) return 0;
    uint32_t total_len = ntohl(total_len_be);
    if (total_len > kMaxFrameSize) return kCodecOversized;
    if (in.ReadableBytes() < 4 + static_cast<size_t>(total_len)) return 0;
    return static_cast<int>(4 + total_len);
}

}  // namespace xrpc
