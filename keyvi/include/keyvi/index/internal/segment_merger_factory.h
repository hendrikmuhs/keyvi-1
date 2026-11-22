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
#ifndef KEYVI_INDEX_INTERNAL_SEGMENT_MERGER_FACTORY_H_
#define KEYVI_INDEX_INTERNAL_SEGMENT_MERGER_FACTORY_H_

#include <memory>

#include "keyvi/dictionary/dictionary_merger.h"
#include "keyvi/dictionary/dictionary_types.h"
#include "keyvi/util/configuration.h"

namespace keyvi {
namespace index {
namespace internal {

/**
 * Creates mergers for index segments.
 *
 * Index segments can be migrated from JSON (JsonValueStore) to JSON2 (JsonValueStore2) while merging. This is only
 * available for index segments, general merges require inputs of the same type (see ValueStoreMigration).
 */
class SegmentMergerFactory final {
 public:
  /**
   * Merger that writes a JSON2 segment, inputs can be JSON2 or JSON segments (compressed JSON values are
   * decompressed and compressed with the compression of the output).
   *
   * The compression of the output is the compression of the JSON2 inputs or, if all inputs are JSON segments,
   * the compression given in params (default: no compression).
   */
  static std::unique_ptr<dictionary::Json2DictionaryMerger> CreateJson2SegmentMerger(
      const keyvi::util::parameters_t& params = keyvi::util::parameters_t()) {
    return std::make_unique<dictionary::Json2DictionaryMerger>(params, dictionary::ValueStoreMigration());
  }
};

} /* namespace internal */
} /* namespace index */
} /* namespace keyvi */

#endif  // KEYVI_INDEX_INTERNAL_SEGMENT_MERGER_FACTORY_H_
