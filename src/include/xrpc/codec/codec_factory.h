#pragma once

#include <memory>
#include "xrpc/codec/codec.h"

enum class ProtocolDetection {
  kNeedMore,  // not enough bytes to decide yet (must wait for more data)
  kLegacy,
  kXRpc,
  kInvalid,
};

class CodecFactory {
 public:
  // ---- 协议识别：至少需要 2 字节 Magic 才能作出判断 ----
  static ProtocolDetection DetectProtocol(const NoncontiguousBuffer& in);

  // ---- 自动检测：首包不足 2 字节时返回 nullptr，调用方必须等待 ----
  static std::unique_ptr<ServerCodec> CreateServerCodec(const NoncontiguousBuffer& in);

  // ---- 手动指定 ----
  static std::unique_ptr<ServerCodec> CreateServerCodec(bool useXrpc);
  static std::unique_ptr<ClientCodec> CreateClientCodec(bool useXrpc);

 private:
  CodecFactory() = default;
};
