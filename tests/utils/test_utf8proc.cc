/** Copyright 2020 Alibaba Group Holding Limited.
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

#include <gtest/gtest.h>

#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "include/utf8proc_wrapper.h"

namespace neug::utf8proc {

TEST(Utf8ProcTest, PrefixUpperBounds) {
  const std::string max_scalar = "\U0010ffff";
  const std::vector<std::pair<std::string, std::string>> cases = {
      {"abc", "abd"},          {std::string("a\0", 2), std::string("a\1", 2)},
      {"\x7f", "\u0080"},      {"\u07ff", "\u0800"},
      {"\ud7ff", "\ue000"},    {"\uffff", "\U00010000"},
      {"a" + max_scalar, "b"}, {"a" + max_scalar + max_scalar, "b"}};
  for (const auto& [prefix, expected] : cases) {
    auto upper = Utf8Proc::findNextLegalUtf8(prefix);
    ASSERT_TRUE(upper);
    EXPECT_EQ(*upper, expected);
    EXPECT_TRUE(Utf8Proc::isValid(upper->data(), upper->size()));
    EXPECT_GT(*upper, prefix);
    EXPECT_GT(*upper, prefix + "suffix");
  }
}

TEST(Utf8ProcTest, PrefixWithoutFiniteUpperBound) {
  const std::string max_scalar = "\U0010ffff";
  EXPECT_FALSE(Utf8Proc::findNextLegalUtf8(""));
  EXPECT_FALSE(Utf8Proc::findNextLegalUtf8(max_scalar));
  EXPECT_FALSE(Utf8Proc::findNextLegalUtf8(max_scalar + max_scalar));
}

TEST(Utf8ProcTest, RejectsMalformedPrefix) {
  for (const std::string invalid :
       {"\x80", "\xc0\xaf", "\xed\xa0\x80", "\xf4\x90\x80\x80", "\xe2\x82"}) {
    EXPECT_THROW(Utf8Proc::findNextLegalUtf8(invalid), std::invalid_argument);
  }
}

}  // namespace neug::utf8proc
