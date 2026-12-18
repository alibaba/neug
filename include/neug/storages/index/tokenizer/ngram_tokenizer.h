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

#pragma once

#include <cstddef>
#include <functional>
#include <string_view>

#include "neug/utils/api.h"

namespace neug::tokenizer {

// TODO: Design a NeugTokenizer base class for pluggable tokenizers shared by
// TEXT and native full-text indexes.
class NEUG_API NGramTokenizer {
 public:
  explicit NGramTokenizer(size_t n);

  // The token borrows the input bytes in [begin, end).
  using Callback =
      std::function<void(std::string_view token, size_t begin, size_t end)>;

  // Emit every overlapping window in order, including repeated tokens.
  // Invalid UTF-8 returns false without emitting. Short inputs emit nothing.
  bool Tokenize(std::string_view text, const Callback& emit) const;
  bool HasToken(std::string_view text) const;

 private:
  size_t n_;
};

}  // namespace neug::tokenizer
