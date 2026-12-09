/** Copyright 2026 Alibaba Group Holding Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <gtest/gtest.h>

#include <array>
#include <cerrno>
#include <string>

#ifndef _WIN32
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "neug/utils/uuid.h"

TEST(UUIDTest, UsesVersionFourFormat) {
  const auto uuid = neug::UUIDGenerator::Generate();
  ASSERT_EQ(uuid.size(), 36);
  EXPECT_EQ(uuid[14], '4');
  EXPECT_NE(std::string("89ab").find(uuid[19]), std::string::npos);
  for (size_t i = 0; i < uuid.size(); ++i) {
    if (i == 8 || i == 13 || i == 18 || i == 23) {
      EXPECT_EQ(uuid[i], '-');
    } else {
      EXPECT_NE(std::string("0123456789abcdef").find(uuid[i]),
                std::string::npos);
    }
  }
}

#ifndef _WIN32
TEST(UUIDTest, ForkedChildrenDoNotRepeatParentOrSiblingSequence) {
  // Seed the calling thread before fork, exactly as database setup does.
  neug::UUIDGenerator::Generate();
  std::array<std::string, 2> child_sequences;
  for (auto& sequence : child_sequences) {
    int result_pipe[2];
    ASSERT_EQ(::pipe(result_pipe), 0);
    const auto child = ::fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
      ::close(result_pipe[0]);
      std::string result;
      for (int i = 0; i < 4; ++i) {
        result += neug::UUIDGenerator::Generate();
      }
      size_t sent = 0;
      while (sent < result.size()) {
        const auto n =
            ::write(result_pipe[1], result.data() + sent, result.size() - sent);
        if (n < 0 && errno == EINTR) {
          continue;
        }
        if (n <= 0) {
          ::_exit(1);
        }
        sent += n;
      }
      ::close(result_pipe[1]);
      ::_exit(0);
    }
    ::close(result_pipe[1]);
    std::array<char, 144> buffer{};
    while (true) {
      const auto n = ::read(result_pipe[0], buffer.data(), buffer.size());
      if (n < 0 && errno == EINTR) {
        continue;
      }
      if (n <= 0) {
        EXPECT_EQ(n, 0);
        break;
      }
      sequence.append(buffer.data(), n);
    }
    ::close(result_pipe[0]);
    int status = 0;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);
    ASSERT_EQ(sequence.size(), buffer.size());
  }
  // The parent has not advanced its engine between the two forks.
  std::string parent_sequence;
  for (int i = 0; i < 4; ++i) {
    parent_sequence += neug::UUIDGenerator::Generate();
  }
  EXPECT_NE(child_sequences[0], child_sequences[1]);
  for (const auto& sequence : child_sequences) {
    EXPECT_NE(sequence, parent_sequence);
  }
}
#endif
