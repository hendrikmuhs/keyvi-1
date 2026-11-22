//
// keyvi - A key value store.
//
// Copyright 2026 Hendrik Muhs<hendrik.muhs@gmail.com>
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
#ifndef KEYVI_INDEX_INTERNAL_SEGMENT_COMPILER_H_
#define KEYVI_INDEX_INTERNAL_SEGMENT_COMPILER_H_

#include <memory>
#include <string>

#include "keyvi/dictionary/dictionary_types.h"
#include "keyvi/util/configuration.h"

namespace keyvi {
namespace index {
namespace internal {

/**
 * Compiler for index segments, independent of the value store type of the segment.
 */
class SegmentCompiler {
 public:
  virtual ~SegmentCompiler() = default;

  virtual void Add(const std::string& key, const std::string& value) = 0;
  virtual void Delete(const std::string& key) = 0;
  virtual void Compile() = 0;
  virtual void WriteToFile(const std::string& filename) = 0;

  /** Creates a compiler for JSON or (if json2) JSON2 segments. */
  static std::shared_ptr<SegmentCompiler> Create(bool json2, const keyvi::util::parameters_t& params);
};

namespace detail {
template <typename CompilerT>
class SegmentCompilerImpl final : public SegmentCompiler {
 public:
  explicit SegmentCompilerImpl(const keyvi::util::parameters_t& params) : compiler_(params) {}

  void Add(const std::string& key, const std::string& value) override { compiler_.Add(key, value); }
  void Delete(const std::string& key) override { compiler_.Delete(key); }
  void Compile() override { compiler_.Compile(); }
  void WriteToFile(const std::string& filename) override { compiler_.WriteToFile(filename); }

 private:
  CompilerT compiler_;
};
} /* namespace detail */

inline std::shared_ptr<SegmentCompiler> SegmentCompiler::Create(bool json2, const keyvi::util::parameters_t& params) {
  if (json2) {
    return std::make_shared<detail::SegmentCompilerImpl<dictionary::Json2DictionaryIndexCompiler>>(params);
  }
  return std::make_shared<detail::SegmentCompilerImpl<dictionary::JsonDictionaryIndexCompiler>>(params);
}

} /* namespace internal */
} /* namespace index */
} /* namespace keyvi */

#endif  // KEYVI_INDEX_INTERNAL_SEGMENT_COMPILER_H_
