#include "xrpc/codec/codec_factory.h"

#include <arpa/inet.h>
#include <cstring>

#include "xrpc/codec/legacy_codec.h"
#include "xrpc/codec/noncontiguous_buffer.h"
#include "xrpc/codec/xrpc_codec.h"

std::unique_ptr<ServerCodec> CreateXRpcServerCodec();
std::unique_ptr<ClientCodec> CreateXRpcClientCodec();

ProtocolDetection CodecFactory::DetectProtocol(const NoncontiguousBuffer& in) {
  if (in.ReadableBytes() < 2) {
    return ProtocolDetection::kNeedMore;
  }
  uint16_t magic_be = 0;
  if (in.Peek(&magic_be, 2) != 2) {
    return ProtocolDetection::kNeedMore;
  }
  uint16_t magic = ntohs(magic_be);
  if (magic == xrpc::kMagicNumber) {
    return ProtocolDetection::kXRpc;
  }
  // Legacy 协议没有魔数，前 4 字节是总长度；只要不是 XRpc 魔数即按 Legacy 处理。
  // 具体长度合法性由 LegacyServerCodec::CheckAndPick 校验。
  return ProtocolDetection::kLegacy;
}

std::unique_ptr<ServerCodec> CodecFactory::CreateServerCodec(
    const NoncontiguousBuffer& in) {
  switch (DetectProtocol(in)) {
    case ProtocolDetection::kXRpc:
      return CreateXRpcServerCodec();
    case ProtocolDetection::kLegacy:
      return std::make_unique<LegacyServerCodec>();
    case ProtocolDetection::kNeedMore:
    case ProtocolDetection::kInvalid:
      return nullptr;
  }
  return nullptr;
}

std::unique_ptr<ServerCodec> CodecFactory::CreateServerCodec(bool useXrpc) {
  if (useXrpc) {
    return CreateXRpcServerCodec();
  }
  return std::make_unique<LegacyServerCodec>();
}

std::unique_ptr<ClientCodec> CodecFactory::CreateClientCodec(bool useXrpc) {
  if (useXrpc) {
    return CreateXRpcClientCodec();
  }
  return std::make_unique<LegacyClientCodec>();
}
