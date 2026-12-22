// SPDX-License-Identifier: MIT
#include "brotli_codec.h"
#include "brotli_names.h"
#include <brotli/decode.h>
#include <new>
#include "quixote/error.h"

namespace quixote::detail::parquet_brotli {
namespace {
[[noreturn]] void Invalid(const char* message) { throw EngineError(ErrorCode::Invalid, message); }
// The C interface frees by address alone.
struct alignas(std::max_align_t) Header { size_t size; };
}  // namespace

void* Decoder::Allocate(void* opaque, size_t size) noexcept {
  auto& self = *static_cast<Decoder*>(opaque);
  try {
    if (size > SIZE_MAX - sizeof(Header)) throw std::bad_alloc();
    auto* header = static_cast<Header*>(self.resource_->allocate(size + sizeof(Header), alignof(Header)));
    header->size = size;
    return header + 1;
  } catch (...) {
    if (!self.error_) self.error_ = std::current_exception();
    return nullptr;
  }
}

void Decoder::Free(void* opaque, void* address) noexcept {
  if (!address) return;
  auto* header = static_cast<Header*>(address) - 1;
  static_cast<Decoder*>(opaque)->resource_->deallocate(header, header->size + sizeof(Header), alignof(Header));
}

void Decoder::Reset() noexcept {
  BrotliDecoderDestroyInstance(state_);
  state_ = nullptr;
}

void Decoder::Begin(std::span<const std::byte> input, std::span<std::byte> output) {
  Reset();
  error_ = nullptr;
  input_ = input;
  output_ = output;
  state_ = BrotliDecoderCreateInstance(Allocate, Free, this);
  if (error_) std::rethrow_exception(error_);
  if (!state_) throw EngineError(ErrorCode::Internal, "could not initialize Brotli decoder");
}

bool Decoder::Advance(size_t& quantum) {
  while (quantum) {
    // Limit both sides. A few input bytes can expand to a whole page, and a
    // long run of input can produce no output at all.
    const auto input = input_.first(std::min(quantum, input_.size()));
    const auto output = output_.first(std::min(quantum, output_.size()));
    size_t input_left = input.size(), output_left = output.size();
    auto* next_input = reinterpret_cast<const uint8_t*>(input.data());
    auto* next_output = reinterpret_cast<uint8_t*>(output.data());
    const auto result = BrotliDecoderDecompressStream(state_, &input_left, &next_input, &output_left,
                                                      &next_output, nullptr);
    if (error_) std::rethrow_exception(error_);
    const size_t consumed = input.size() - input_left, produced = output.size() - output_left;
    input_ = input_.subspan(consumed);
    output_ = output_.subspan(produced);
    quantum -= std::max<size_t>(1, std::max(consumed, produced));
    switch (result) {
      case BROTLI_DECODER_RESULT_SUCCESS:
        if (!input_.empty()) Invalid("unexpected data after the Brotli stream in a Parquet page");
        if (!output_.empty()) Invalid("Brotli data is shorter than its Parquet page header declares");
        Reset();
        return true;
      case BROTLI_DECODER_RESULT_NEEDS_MORE_INPUT:
        if (input_.empty()) Invalid("truncated Brotli data in a Parquet page");
        break;
      case BROTLI_DECODER_RESULT_NEEDS_MORE_OUTPUT:
        if (output_.empty()) Invalid("Brotli data is longer than its Parquet page header declares");
        break;
      default: Invalid("corrupt Brotli data in a Parquet page");
    }
  }
  return false;
}
}  // namespace quixote::detail::parquet_brotli
