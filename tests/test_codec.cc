#include <arpa/inet.h>

#include <cassert>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>

#include "xrpc/codec/codec_factory.h"
#include "xrpc/codec/legacy_codec.h"
#include "xrpc/codec/noncontiguous_buffer.h"
#include "xrpc/codec/protocol_message.h"
#include "xrpc/codec/xrpc_codec.h"
#include "xrpc/rpc/error_code.h"

namespace {

void Check(bool condition, const char* message) {
  if (!condition) {
    std::cerr << "CHECK FAILED: " << message << std::endl;
    std::abort();
  }
}

NoncontiguousBuffer MakeLegacyRequest(const std::string& service,
                                      const std::string& method,
                                      const std::string& body) {
  ProtocolMessage msg;
  msg.service_name = service;
  msg.method_name = method;
  msg.body = body;
  ClientContext ctx;
  ctx.service_name = service;
  ctx.method_name = method;
  LegacyClientCodec codec;
  NoncontiguousBuffer out;
  Check(codec.ZeroCopyEncode(ctx, msg, out) == xrpc::kCodecOk,
        "legacy encode");
  return out;
}

ProtocolMessage MakeXrpcRequest(uint64_t request_id, const std::string& func,
                                const std::string& body) {
  ProtocolMessage msg;
  msg.version = ProtocolVersion::kXRpc;
  msg.request_id = request_id;
  msg.func_name = func;
  msg.body = body;
  msg.message_type = MessageType::kRequest;
  msg.stream_type = StreamType::kUnary;
  msg.trans_info["trace-id"] = "abc";
  ClientContext ctx;
  ctx.timeout_ms = 1234;
  auto codec = CodecFactory::CreateClientCodec(true);
  NoncontiguousBuffer out;
  Check(codec->ZeroCopyEncode(ctx, msg, out) == xrpc::kCodecOk,
        "xrpc encode");
  // decode request back through server codec
  auto server = CodecFactory::CreateServerCodec(true);
  std::any metadata;
  int frame = server->CheckAndPick(nullptr, out, metadata);
  Check(frame == static_cast<int>(out.ReadableBytes()), "xrpc frame size");
  ProtocolMessage decoded;
  Check(server->ZeroCopyDecode(nullptr, out, decoded) == xrpc::kCodecOk,
        "xrpc server decode");
  Check(decoded.request_id == request_id, "xrpc request id");
  Check(decoded.func_name == func, "xrpc func name");
  Check(decoded.body == body, "xrpc body");
  Check(decoded.trans_info.at("trace-id") == "abc", "xrpc trans info");
  return decoded;
}

void TestFactoryDetection() {
  NoncontiguousBuffer one;
  const char b = 0x4B;
  one.Append(&b, 1);
  Check(CodecFactory::DetectProtocol(one) == ProtocolDetection::kNeedMore,
        "1 byte must wait");
  Check(CodecFactory::CreateServerCodec(one) == nullptr,
        "factory must not guess on 1 byte");

  NoncontiguousBuffer magic;
  const uint16_t m = htons(xrpc::kMagicNumber);
  magic.Append(&m, 2);
  Check(CodecFactory::DetectProtocol(magic) == ProtocolDetection::kXRpc,
        "xrpc magic detection");
  Check(CodecFactory::CreateServerCodec(magic) != nullptr,
        "xrpc codec creation");

  NoncontiguousBuffer legacy;
  const uint32_t len = htonl(8);
  legacy.Append(&len, 4);
  Check(CodecFactory::DetectProtocol(legacy) == ProtocolDetection::kLegacy,
        "legacy detection");
  Check(CodecFactory::CreateServerCodec(legacy) != nullptr,
        "legacy codec creation");
}

void TestLegacyRoundTrip() {
  NoncontiguousBuffer request =
      MakeLegacyRequest("UserServiceRpc", "Login", "payload");
  auto server = CodecFactory::CreateServerCodec(false);
  std::any metadata;
  int frame = server->CheckAndPick(nullptr, request, metadata);
  Check(frame == static_cast<int>(request.ReadableBytes()),
        "legacy frame size");
  ProtocolMessage decoded;
  Check(server->ZeroCopyDecode(nullptr, request, decoded) == xrpc::kCodecOk,
        "legacy decode");
  Check(decoded.service_name == "UserServiceRpc", "legacy service");
  Check(decoded.method_name == "Login", "legacy method");
  Check(decoded.body == "payload", "legacy body");

  ProtocolMessage response;
  response.body = "response";
  response.message_type = MessageType::kResponse;
  NoncontiguousBuffer out;
  Check(server->ZeroCopyEncode(nullptr, response, out) == xrpc::kCodecOk,
        "legacy response encode");
  LegacyClientCodec client;
  ClientContextPtr ctx = std::make_shared<ClientContext>();
  ProtocolMessage client_resp;
  Check(client.ZeroCopyDecode(ctx, out, client_resp) == xrpc::kCodecOk,
        "legacy response decode");
  Check(client_resp.body == "response", "legacy response body");
}

void TestLegacyInvalidHeader() {
  // total_len = 4 (only HeaderLen), header_len = 5 > total_len - 4.
  uint32_t total = htonl(4);
  uint32_t header = htonl(5);
  uint32_t padding = htonl(0);
  NoncontiguousBuffer bad;
  bad.Append(&total, 4);
  bad.Append(&header, 4);
  bad.Append(&padding, 4);
  LegacyServerCodec codec;
  std::any metadata;
  int ret = codec.CheckAndPick(nullptr, bad, metadata);
  Check(ret == xrpc::kCodecParseError, "legacy invalid header_len rejected");

  // header_len = UINT32_MAX must not allocate or underflow.
  uint32_t huge = htonl(0xFFFFFFFFu);
  NoncontiguousBuffer huge_buf;
  huge_buf.Append(&total, 4);
  huge_buf.Append(&huge, 4);
  huge_buf.Append(&padding, 4);
  Check(codec.CheckAndPick(nullptr, huge_buf, metadata) ==
            xrpc::kCodecParseError,
        "legacy huge header_len rejected");

  // total_len zero is invalid.
  uint32_t zero = htonl(0);
  NoncontiguousBuffer zero_buf;
  zero_buf.Append(&zero, 4);
  Check(codec.CheckAndPick(nullptr, zero_buf, metadata) ==
            xrpc::kCodecParseError,
        "legacy zero total_len rejected");
}

void TestXrpcRoundTrip() {
  ProtocolMessage req = MakeXrpcRequest(42, "UserServiceRpc/Login", "body");
  Check(req.service_name == "UserServiceRpc", "xrpc service split");
  Check(req.method_name == "Login", "xrpc method split");

  // Leading slash form should normalize to the same service/method.
  ProtocolMessage req2 = MakeXrpcRequest(43, "/UserServiceRpc/Login", "body2");
  Check(req2.service_name == "UserServiceRpc", "xrpc slash service split");
  Check(req2.method_name == "Login", "xrpc slash method split");

  // Build server response and decode on client.
  ProtocolMessage resp;
  resp.version = ProtocolVersion::kXRpc;
  resp.request_id = 42;
  resp.stream_id = 7;
  resp.ret_code = 0;
  resp.body = "response-body";
  resp.trans_info["trace-id"] = "abc";
  resp.message_type = MessageType::kResponse;
  NoncontiguousBuffer out;
  auto server = CodecFactory::CreateServerCodec(true);
  Check(server->ZeroCopyEncode(nullptr, resp, out) == xrpc::kCodecOk,
        "xrpc response encode");
  auto client = CodecFactory::CreateClientCodec(true);
  ClientContextPtr ctx = std::make_shared<ClientContext>();
  ProtocolMessage decoded;
  Check(client->ZeroCopyDecode(ctx, out, decoded) == xrpc::kCodecOk,
        "xrpc client decode");
  Check(decoded.request_id == 42, "xrpc response request id");
  Check(decoded.stream_id == 7, "xrpc response stream id");
  Check(decoded.ret_code == 0, "xrpc response ret code");
  Check(decoded.body == "response-body", "xrpc response body");
  Check(decoded.trans_info.at("trace-id") == "abc", "xrpc response trans info");
}

void TestXrpcInvalidFrames() {
  ProtocolMessage msg;
  msg.version = ProtocolVersion::kXRpc;
  msg.request_id = 1;
  msg.func_name = "Service/Method";
  msg.body = "x";
  ClientContext ctx;
  auto client = CodecFactory::CreateClientCodec(true);
  NoncontiguousBuffer encoded;
  Check(client->ZeroCopyEncode(ctx, msg, encoded) == xrpc::kCodecOk,
        "xrpc encode invalid base");

  std::string bytes = encoded.ToString();
  Check(bytes.size() >= 16, "encoded frame size");

  // Bad magic.
  std::string bad_magic = bytes;
  bad_magic[0] = 0;
  NoncontiguousBuffer bm(bad_magic);
  auto server = CodecFactory::CreateServerCodec(true);
  std::any metadata;
  Check(server->CheckAndPick(nullptr, bm, metadata) ==
            xrpc::kCodecInvalidMagic,
        "invalid magic rejected");

  // Invalid message type / reserved field.
  std::string bad_type = bytes;
  bad_type[2] = 9;
  NoncontiguousBuffer bt(bad_type);
  Check(server->CheckAndPick(nullptr, bt, metadata) ==
            xrpc::kCodecParseError,
        "invalid message type rejected");

  std::string bad_reserved = bytes;
  bad_reserved[14] = 1;
  NoncontiguousBuffer br(bad_reserved);
  Check(server->CheckAndPick(nullptr, br, metadata) ==
            xrpc::kCodecParseError,
        "nonzero reserved rejected");

  // Header size larger than total_size - fixed header.
  std::string bad_header = bytes;
  uint32_t ts_net = 0;
  std::memcpy(&ts_net, bad_header.data() + 4, 4);
  uint32_t ts = ntohl(ts_net);
  uint16_t hs_net = htons(static_cast<uint16_t>(ts));
  std::memcpy(bad_header.data() + 8, &hs_net, 2);
  NoncontiguousBuffer bh(bad_header);
  Check(server->CheckAndPick(nullptr, bh, metadata) ==
            xrpc::kCodecParseError,
        "header size overflow rejected");

  // Client decoder must reject a request-type frame (symmetry check).
  NoncontiguousBuffer client_buf(bytes);
  ProtocolMessage decoded;
  Check(client->ZeroCopyDecode(nullptr, client_buf, decoded) ==
            xrpc::kCodecParseError,
        "client rejects request-type frame");
}

void TestXrpcHalfPacket() {
  ProtocolMessage msg;
  msg.version = ProtocolVersion::kXRpc;
  msg.request_id = 9;
  msg.func_name = "Service/Method";
  msg.body = "body";
  ClientContext ctx;
  auto client = CodecFactory::CreateClientCodec(true);
  NoncontiguousBuffer encoded;
  Check(client->ZeroCopyEncode(ctx, msg, encoded) == xrpc::kCodecOk,
        "xrpc half encode");
  std::string bytes = encoded.ToString();
  for (size_t split = 1; split < bytes.size(); split += 3) {
    NoncontiguousBuffer part(bytes.data(), split);
    auto server = CodecFactory::CreateServerCodec(true);
    std::any metadata;
    Check(server->CheckAndPick(nullptr, part, metadata) == 0,
          "partial xrpc frame waits");
  }
}

}  // namespace

int main() {
  TestFactoryDetection();
  TestLegacyRoundTrip();
  TestLegacyInvalidHeader();
  TestXrpcRoundTrip();
  TestXrpcInvalidFrames();
  TestXrpcHalfPacket();
  std::cout << "test_codec passed" << std::endl;
  return 0;
}
