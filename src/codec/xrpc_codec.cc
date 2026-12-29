#include "xrpc/codec/xrpc_codec.h"

#include <arpa/inet.h>
#include <cstring>
#include <limits>

#include "xrpc/codec/codec.h"
#include "xrpc/codec/codec_validation.h"
#include "xrpc/codec/connection_ptr.h"
#include "xrpc/codec/noncontiguous_buffer.h"
#include "xrpc/codec/protocol_message.h"
#include "xrpc/protocol/xrpc_protocol.pb.h"

using xrpc::ContentEncoding;
using xrpc::ContentType;
using xrpc::FixedHeader;
using xrpc::MessageType;
using xrpc::RequestProtocol;
using xrpc::ResponseProtocol;
using xrpc::StreamType;
using xrpc::IsValidContentEncoding;
using xrpc::IsValidContentType;
using xrpc::IsValidMessageType;
using xrpc::IsValidStreamType;
using xrpc::ValidateFixedHeader;
using xrpc::kCodecIncomplete;
using xrpc::kCodecInvalidMagic;
using xrpc::kCodecOk;
using xrpc::kCodecOversized;
using xrpc::kCodecParseError;
using xrpc::kCodecSerializeError;
using xrpc::kFixedHeaderSize;
using xrpc::kMagicNumber;
using xrpc::kMaxFrameSize;

class XRpcServerCodec : public ServerCodec {
 public:
  int CheckAndPick(const ConnectionPtr& conn, const NoncontiguousBuffer& in,
                   std::any& metadata) override;
  int ZeroCopyDecode(const ConnectionPtr& conn, NoncontiguousBuffer& in,
                     ProtocolMessage& msg) override;
  int ZeroCopyEncode(const ConnectionPtr& conn, ProtocolMessage& msg,
                     NoncontiguousBuffer& out) override;
};

class XRpcClientCodec : public ClientCodec {
 public:
  int ZeroCopyEncode(const ClientContext& ctx, ProtocolMessage& msg,
                     NoncontiguousBuffer& out) override;
  int ZeroCopyDecode(const ClientContextPtr& ctx, NoncontiguousBuffer& in,
                     ProtocolMessage& msg) override;
};

namespace {

int PeekFixedHeader(const NoncontiguousBuffer& in, FixedHeader& fh) {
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


std::string NormalizeServiceName(const std::string& func_name, size_t slash) {
  if (slash == std::string::npos || slash == 0) return "";
  size_t start = (func_name.front() == '/') ? 1 : 0;
  if (slash <= start) return "";
  return func_name.substr(start, slash - start);
}

int ValidateEncodeSizes(const std::string& header_str, size_t body_size,
                        uint16_t* header_size_out, uint32_t* total_size_out) {
  if (header_str.size() > std::numeric_limits<uint16_t>::max()) {
    return kCodecOversized;
  }
  if (body_size > kMaxFrameSize) {
    return kCodecOversized;
  }
  size_t total = kFixedHeaderSize + header_str.size() + body_size;
  if (total > kMaxFrameSize || total > std::numeric_limits<uint32_t>::max()) {
    return kCodecOversized;
  }
  *header_size_out = static_cast<uint16_t>(header_str.size());
  *total_size_out = static_cast<uint32_t>(total);
  return kCodecOk;
}

}  // namespace

int XRpcServerCodec::CheckAndPick(const ConnectionPtr& /*conn*/,
                                  const NoncontiguousBuffer& in,
                                  std::any& /*metadata*/) {
  if (in.ReadableBytes() < kFixedHeaderSize) {
    return 0;
  }
  FixedHeader fh;
  if (PeekFixedHeader(in, fh) != kCodecOk) {
    return 0;
  }
  auto validation = ValidateFixedHeader(fh, true);
  if (!validation.ok) {
    return validation.codec_error;
  }
  if (in.ReadableBytes() < static_cast<size_t>(fh.total_size)) {
    return 0;
  }
  return static_cast<int>(fh.total_size);
}

int XRpcServerCodec::ZeroCopyDecode(const ConnectionPtr& /*conn*/,
                                    NoncontiguousBuffer& in,
                                    ProtocolMessage& msg) {
  msg.Reset();
  msg.version = ProtocolVersion::kXRpc;

  FixedHeader fh;
  if (PeekFixedHeader(in, fh) != kCodecOk) {
    return kCodecIncomplete;
  }
  auto validation = ValidateFixedHeader(fh, true);
  if (!validation.ok) {
    return validation.codec_error;
  }
  if (in.ReadableBytes() < static_cast<size_t>(fh.total_size)) {
    return kCodecIncomplete;
  }

  std::string header_bytes(fh.header_size, '\0');
  if (fh.header_size > 0 &&
      in.Peek(&header_bytes[0], fh.header_size, kFixedHeaderSize) !=
          fh.header_size) {
    return kCodecParseError;
  }
  size_t body_len = fh.BodySize();
  if (body_len > kMaxFrameSize) return kCodecOversized;
  if (body_len > 0) {
    msg.body.resize(body_len);
    if (in.Peek(&msg.body[0], body_len,
                kFixedHeaderSize + static_cast<size_t>(fh.header_size)) !=
        body_len) {
      return kCodecParseError;
    }
  }

  msg.message_type = static_cast<MessageType>(fh.type);
  if (fh.type == static_cast<uint8_t>(MessageType::kRequest) ||
      fh.type == static_cast<uint8_t>(MessageType::kOneway)) {
    RequestProtocol req;
    if (!req.ParseFromString(header_bytes)) {
      return kCodecParseError;
    }
    if (fh.type == static_cast<uint8_t>(MessageType::kRequest) &&
        req.message_type() != 0) {
      return kCodecParseError;
    }
    if (fh.type == static_cast<uint8_t>(MessageType::kOneway) &&
        req.message_type() != 2) {
      return kCodecParseError;
    }
    if (!IsValidContentType(req.content_type()) ||
        !IsValidContentEncoding(req.content_encoding())) {
      return kCodecParseError;
    }
    msg.request_id = req.request_id();
    msg.timeout = req.timeout();
    msg.caller = req.caller();
    msg.callee = req.callee();
    msg.func_name = req.func_name();
    msg.content_type = static_cast<ContentType>(req.content_type());
    msg.content_encoding = static_cast<ContentEncoding>(req.content_encoding());
    msg.caller_app = req.caller_app();
    for (const auto& kv : req.trans_info()) {
      msg.trans_info[kv.first] = kv.second;
    }
    size_t slash = msg.func_name.rfind('/');
    if (slash != std::string::npos && slash + 1 < msg.func_name.size()) {
      msg.service_name = NormalizeServiceName(msg.func_name, slash);
      msg.method_name = msg.func_name.substr(slash + 1);
    } else if (!msg.func_name.empty()) {
      msg.method_name = msg.func_name;
    }
  } else if (fh.type == static_cast<uint8_t>(MessageType::kResponse)) {
    ResponseProtocol resp;
    if (!resp.ParseFromString(header_bytes)) {
      return kCodecParseError;
    }
    if (!IsValidContentType(resp.content_type()) ||
        !IsValidContentEncoding(resp.content_encoding())) {
      return kCodecParseError;
    }
    msg.request_id = resp.request_id();
    msg.ret_code = resp.ret_code();
    msg.error_msg = resp.error_msg();
    msg.content_type = static_cast<ContentType>(resp.content_type());
    msg.content_encoding =
        static_cast<ContentEncoding>(resp.content_encoding());
    for (const auto& kv : resp.trans_info()) {
      msg.trans_info[kv.first] = kv.second;
    }
  } else {
    return kCodecParseError;
  }

  msg.stream_type = static_cast<StreamType>(fh.stream_type);
  msg.stream_id = fh.stream_id;
  in.Skip(static_cast<size_t>(fh.total_size));
  return kCodecOk;
}

int XRpcServerCodec::ZeroCopyEncode(const ConnectionPtr& /*conn*/,
                                    ProtocolMessage& msg,
                                    NoncontiguousBuffer& out) {
  if (!IsValidContentType(static_cast<int32_t>(msg.content_type)) ||
      !IsValidContentEncoding(static_cast<int32_t>(msg.content_encoding)) ||
      !IsValidStreamType(static_cast<uint8_t>(msg.stream_type))) {
    return kCodecSerializeError;
  }
  ResponseProtocol resp;
  resp.set_request_id(msg.request_id);
  resp.set_ret_code(msg.ret_code);
  resp.set_error_msg(msg.error_msg);
  resp.set_content_type(static_cast<int32_t>(msg.content_type));
  resp.set_content_encoding(static_cast<int32_t>(msg.content_encoding));
  for (const auto& kv : msg.trans_info) {
    (*resp.mutable_trans_info())[kv.first] = kv.second;
  }

  std::string header_str;
  if (!resp.SerializeToString(&header_str)) {
    return kCodecSerializeError;
  }
  uint16_t header_size = 0;
  uint32_t total_size = 0;
  int size_ret =
      ValidateEncodeSizes(header_str, msg.body.size(), &header_size, &total_size);
  if (size_ret != kCodecOk) return size_ret;

  FixedHeader fh;
  fh.magic = kMagicNumber;
  fh.type = static_cast<uint8_t>(MessageType::kResponse);
  fh.stream_type = static_cast<uint8_t>(msg.stream_type);
  fh.header_size = header_size;
  fh.stream_id = msg.stream_id;
  fh.total_size = total_size;
  fh.reserved = 0;
  fh.HToN();

  out.Append(&fh, kFixedHeaderSize);
  out.Append(header_str);
  if (!msg.body.empty()) out.Append(msg.body);
  return kCodecOk;
}

int XRpcClientCodec::ZeroCopyEncode(const ClientContext& ctx,
                                    ProtocolMessage& msg,
                                    NoncontiguousBuffer& out) {
  if (!IsValidContentType(static_cast<int32_t>(msg.content_type)) ||
      !IsValidContentEncoding(static_cast<int32_t>(msg.content_encoding)) ||
      !IsValidStreamType(static_cast<uint8_t>(msg.stream_type))) {
    return kCodecSerializeError;
  }
  if (msg.message_type != MessageType::kRequest &&
      msg.message_type != MessageType::kOneway) {
    return kCodecSerializeError;
  }

  RequestProtocol req;
  req.set_request_id(msg.request_id != 0 ? msg.request_id : ctx.request_id);
  req.set_timeout(msg.timeout > 0 ? msg.timeout : ctx.timeout_ms);
  req.set_caller(msg.caller.empty() ? ctx.caller : msg.caller);
  req.set_callee(msg.callee);
  std::string func_name = msg.func_name;
  if (func_name.empty() && !msg.service_name.empty() && !msg.method_name.empty()) {
    func_name = msg.service_name + "/" + msg.method_name;
  } else if (func_name.empty() && !ctx.service_name.empty() &&
             !ctx.method_name.empty()) {
    func_name = ctx.service_name + "/" + ctx.method_name;
  }
  req.set_func_name(func_name);
  req.set_content_type(static_cast<int32_t>(msg.content_type));
  req.set_content_encoding(static_cast<int32_t>(msg.content_encoding));
  req.set_caller_app(msg.caller_app.empty() ? ctx.caller_app : msg.caller_app);
  req.set_message_type(msg.message_type == MessageType::kOneway ? 2 : 0);
  for (const auto& kv : msg.trans_info) {
    (*req.mutable_trans_info())[kv.first] = kv.second;
  }

  std::string header_str;
  if (!req.SerializeToString(&header_str)) {
    return kCodecSerializeError;
  }
  uint16_t header_size = 0;
  uint32_t total_size = 0;
  int size_ret =
      ValidateEncodeSizes(header_str, msg.body.size(), &header_size, &total_size);
  if (size_ret != kCodecOk) return size_ret;

  FixedHeader fh;
  fh.magic = kMagicNumber;
  fh.type = static_cast<uint8_t>(msg.message_type);
  fh.stream_type = static_cast<uint8_t>(msg.stream_type);
  fh.header_size = header_size;
  fh.stream_id = msg.stream_id;
  fh.total_size = total_size;
  fh.reserved = 0;
  fh.HToN();

  out.Append(&fh, kFixedHeaderSize);
  out.Append(header_str);
  if (!msg.body.empty()) out.Append(msg.body);
  return kCodecOk;
}

int XRpcClientCodec::ZeroCopyDecode(const ClientContextPtr& ctx,
                                    NoncontiguousBuffer& in,
                                    ProtocolMessage& msg) {
  msg.Reset();
  msg.version = ProtocolVersion::kXRpc;
  msg.message_type = MessageType::kResponse;

  if (in.ReadableBytes() < kFixedHeaderSize) {
    return kCodecIncomplete;
  }
  FixedHeader fh;
  if (PeekFixedHeader(in, fh) != kCodecOk) {
    return kCodecIncomplete;
  }
  auto validation = ValidateFixedHeader(fh, false);
  if (!validation.ok) {
    return validation.codec_error;
  }
  if (in.ReadableBytes() < static_cast<size_t>(fh.total_size)) {
    return kCodecIncomplete;
  }

  std::string header_bytes(fh.header_size, '\0');
  if (fh.header_size > 0 &&
      in.Peek(&header_bytes[0], fh.header_size, kFixedHeaderSize) !=
          fh.header_size) {
    return kCodecParseError;
  }
  size_t body_len = fh.BodySize();
  if (body_len > kMaxFrameSize) return kCodecOversized;
  if (body_len > 0) {
    msg.body.resize(body_len);
    if (in.Peek(&msg.body[0], body_len,
                kFixedHeaderSize + static_cast<size_t>(fh.header_size)) !=
        body_len) {
      return kCodecParseError;
    }
  }

  ResponseProtocol resp;
  if (!resp.ParseFromString(header_bytes)) {
    return kCodecParseError;
  }
  if (!IsValidContentType(resp.content_type()) ||
      !IsValidContentEncoding(resp.content_encoding())) {
    return kCodecParseError;
  }
  msg.request_id = resp.request_id();
  if (ctx && ctx->request_id != 0 && msg.request_id != ctx->request_id) {
    return kCodecParseError;
  }
  msg.ret_code = resp.ret_code();
  msg.error_msg = resp.error_msg();
  msg.content_type = static_cast<ContentType>(resp.content_type());
  msg.content_encoding = static_cast<ContentEncoding>(resp.content_encoding());
  for (const auto& kv : resp.trans_info()) {
    msg.trans_info[kv.first] = kv.second;
  }
  msg.stream_type = static_cast<StreamType>(fh.stream_type);
  msg.stream_id = fh.stream_id;

  in.Skip(static_cast<size_t>(fh.total_size));
  return kCodecOk;
}

std::unique_ptr<ServerCodec> CreateXRpcServerCodec() {
  return std::make_unique<XRpcServerCodec>();
}
std::unique_ptr<ClientCodec> CreateXRpcClientCodec() {
  return std::make_unique<XRpcClientCodec>();
}
