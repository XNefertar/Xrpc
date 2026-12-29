#include "xrpc/codec/legacy_codec.h"

#include <arpa/inet.h>
#include <cstring>
#include <limits>

#include "xrpc/codec/noncontiguous_buffer.h"
#include "xrpc/codec/protocol_message.h"
#include "xrpc/codec/xrpc_codec.h"
#include "xrpc/protocol/rpc_header.pb.h"

using xrpc::kCodecIncomplete;
using xrpc::kCodecOk;
using xrpc::kCodecOversized;
using xrpc::kCodecParseError;
using xrpc::kCodecSerializeError;
using xrpc::kMaxFrameSize;


int LegacyServerCodec::CheckAndPick(const ConnectionPtr& /*conn*/,
                                    const NoncontiguousBuffer& in,
                                    std::any& /*metadata*/) {
  if (in.ReadableBytes() < 4) {
    return 0;
  }
  uint32_t total_len_be = 0;
  in.Peek(&total_len_be, 4);
  uint32_t total_len = ntohl(total_len_be);

  if (total_len < 4 || total_len > kMaxFrameSize) {
    return total_len > kMaxFrameSize ? kCodecOversized : kCodecParseError;
  }
  if (in.ReadableBytes() < 8) {
    return 0;  // 需要 HeaderLen
  }
  uint32_t header_len_be = 0;
  in.Peek(&header_len_be, 4, 4);
  uint32_t header_len = ntohl(header_len_be);
  if (header_len > total_len - 4) {
    return kCodecParseError;
  }
  if (in.ReadableBytes() < 4 + static_cast<size_t>(total_len)) {
    return 0;
  }
  return static_cast<int>(4 + total_len);
}

int LegacyServerCodec::ZeroCopyDecode(const ConnectionPtr& /*conn*/,
                                      NoncontiguousBuffer& in,
                                      ProtocolMessage& msg) {
  msg.Reset();
  msg.version = ProtocolVersion::kLegacy;

  if (in.ReadableBytes() < 8) {
    return kCodecIncomplete;
  }
  uint32_t total_len_be = 0;
  uint32_t header_len_be = 0;
  in.Peek(&total_len_be, 4, 0);
  in.Peek(&header_len_be, 4, 4);
  uint32_t total_len = ntohl(total_len_be);
  uint32_t header_len = ntohl(header_len_be);

  if (total_len < 4) return kCodecParseError;
  if (total_len > kMaxFrameSize) return kCodecOversized;
  if (header_len > total_len - 4) return kCodecParseError;
  if (static_cast<size_t>(total_len) + 4 > in.ReadableBytes()) {
    return kCodecIncomplete;
  }

  std::string header_bytes(header_len, '\0');
  if (header_len > 0 && in.Peek(&header_bytes[0], header_len, 8) != header_len) {
    return kCodecParseError;
  }

  xrpc::RpcHeader rpc_header;
  if (!rpc_header.ParseFromString(header_bytes)) {
    return kCodecParseError;
  }

  size_t body_len = total_len - 4 - header_len;
  if (body_len > kMaxFrameSize) return kCodecOversized;
  if (body_len > 0) {
    msg.body.resize(body_len);
    if (in.Peek(&msg.body[0], body_len, 8 + header_len) != body_len) {
      return kCodecParseError;
    }
  }
  if (rpc_header.args_size() > body_len) {
    return kCodecParseError;
  }

  msg.service_name = rpc_header.service_name();
  msg.method_name = rpc_header.method_name();
  msg.args_size = rpc_header.args_size();

  in.Skip(4 + static_cast<size_t>(total_len));
  return kCodecOk;
}

int LegacyServerCodec::ZeroCopyEncode(const ConnectionPtr& /*conn*/,
                                      ProtocolMessage& msg,
                                      NoncontiguousBuffer& out) {
  if (msg.body.size() > kMaxFrameSize ||
      msg.body.size() > std::numeric_limits<uint32_t>::max()) {
    return kCodecOversized;
  }
  uint32_t body_len = static_cast<uint32_t>(msg.body.size());
  uint32_t net_total = htonl(body_len);
  out.Append(&net_total, 4);
  if (body_len > 0) {
    out.Append(msg.body.data(), body_len);
  }
  return kCodecOk;
}

int LegacyClientCodec::ZeroCopyEncode(const ClientContext& ctx,
                                      ProtocolMessage& msg,
                                      NoncontiguousBuffer& out) {
  msg.version = ProtocolVersion::kLegacy;

  if (msg.body.size() > kMaxFrameSize) {
    return kCodecOversized;
  }
  xrpc::RpcHeader rpc_header;
  rpc_header.set_service_name(msg.service_name.empty() ? ctx.service_name
                                                       : msg.service_name);
  rpc_header.set_method_name(msg.method_name.empty() ? ctx.method_name
                                                     : msg.method_name);
  rpc_header.set_args_size(static_cast<uint32_t>(msg.body.size()));

  std::string header_str;
  if (!rpc_header.SerializeToString(&header_str)) {
    return kCodecSerializeError;
  }
  if (header_str.size() > kMaxFrameSize ||
      header_str.size() > std::numeric_limits<uint32_t>::max()) {
    return kCodecOversized;
  }
  size_t total_len_sz = 4 + header_str.size() + msg.body.size();
  if (total_len_sz > kMaxFrameSize ||
      total_len_sz > std::numeric_limits<uint32_t>::max()) {
    return kCodecOversized;
  }

  uint32_t header_len = static_cast<uint32_t>(header_str.size());
  uint32_t total_len = static_cast<uint32_t>(total_len_sz);
  uint32_t net_total = htonl(total_len);
  uint32_t net_header = htonl(header_len);

  out.Append(&net_total, 4);
  out.Append(&net_header, 4);
  out.Append(header_str);
  if (!msg.body.empty()) {
    out.Append(msg.body);
  }
  return kCodecOk;
}

int LegacyClientCodec::ZeroCopyDecode(const ClientContextPtr& /*ctx*/,
                                      NoncontiguousBuffer& in,
                                      ProtocolMessage& msg) {
  msg.Reset();
  msg.version = ProtocolVersion::kLegacy;
  msg.message_type = MessageType::kResponse;

  if (in.ReadableBytes() < 4) {
    return kCodecIncomplete;
  }
  uint32_t total_len_be = 0;
  in.Peek(&total_len_be, 4);
  uint32_t total_len = ntohl(total_len_be);
  if (total_len > kMaxFrameSize) return kCodecOversized;
  if (in.ReadableBytes() < 4 + static_cast<size_t>(total_len)) {
    return kCodecIncomplete;
  }
  msg.body.resize(total_len);
  if (total_len > 0 && in.Peek(&msg.body[0], total_len, 4) != total_len) {
    return kCodecParseError;
  }
  in.Skip(4 + static_cast<size_t>(total_len));
  return kCodecOk;
}
