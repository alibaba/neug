/**
 * Copyright 2020 Alibaba Group Holding Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "neug/storages/index/tokenizer/ngram_tokenizer.h"

#include <stdexcept>

#include "utf8proc/include/utf8proc_wrapper.h"

namespace neug::tokenizer {
namespace {

// Input has already been validated. Skip the continuation bytes.
size_t NextBoundary(std::string_view text, size_t pos) {
  ++pos;
  while (pos < text.size() && (text[pos] & 0xc0) == 0x80) {
    ++pos;
  }
  return pos;
}

size_t FirstEnd(std::string_view text, size_t n) {
  size_t end = 0;
  for (size_t i = 0; i < n; ++i) {
    if (end == text.size()) {
      return std::string_view::npos;
    }
    end = NextBoundary(text, end);
  }
  return end;
}

}  // namespace

NGramTokenizer::NGramTokenizer(size_t n) : n_(n) {
  if (n == 0) {
    throw std::invalid_argument("N-gram size must be positive");
  }
}

bool NGramTokenizer::HasToken(std::string_view text) const {
  return utf8proc::Utf8Proc::isValid(text.data(), text.size()) &&
         FirstEnd(text, n_) != std::string_view::npos;
}

bool NGramTokenizer::Tokenize(std::string_view text,
                              const Callback& emit) const {
  if (!utf8proc::Utf8Proc::isValid(text.data(), text.size())) {
    return false;
  }
  size_t begin = 0;
  size_t end = FirstEnd(text, n_);
  while (end != std::string_view::npos) {
    emit(text.substr(begin, end - begin), begin, end);
    if (end == text.size()) {
      break;
    }
    begin = NextBoundary(text, begin);
    end = NextBoundary(text, end);
  }
  return true;
}

}  // namespace neug::tokenizer
