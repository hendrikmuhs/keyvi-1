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

#include "keyvi/index/internal/segment_merger_factory.h"

#include <cstdio>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <boost/filesystem.hpp>
#include <boost/test/unit_test.hpp>

#include "keyvi/dictionary/dictionary.h"
#include "keyvi/dictionary/dictionary_properties.h"
#include "keyvi/dictionary/dictionary_types.h"
#include "keyvi/util/configuration.h"

namespace keyvi {
namespace index {
namespace internal {

namespace {

using key_values_t = std::vector<std::pair<std::string, std::string>>;

/** removes the files on destruction */
struct TempFiles {
  std::vector<std::string> files;

  std::string New(const std::string& name) {
    boost::filesystem::path path = boost::filesystem::temp_directory_path();
    path /= boost::filesystem::unique_path("keyvi-segment-merger-test-%%%%-%%%%-" + name + ".kv");
    files.push_back(path.string());
    return files.back();
  }

  ~TempFiles() {
    for (const auto& file : files) {
      std::remove(file.c_str());
    }
  }
};

template <typename CompilerT>
void Compile(const std::string& filename, const keyvi::util::parameters_t& params, const key_values_t& data) {
  CompilerT compiler(params);
  for (const auto& [key, value] : data) {
    compiler.Add(key, value);
  }
  compiler.Compile();
  compiler.WriteToFile(filename);
}

void CompileJson(const std::string& filename, const std::string& compression, const std::string& threshold,
                 const key_values_t& data) {
  Compile<dictionary::JsonDictionaryCompiler>(
      filename, {{"memory_limit_mb", "10"}, {COMPRESSION_KEY, compression}, {COMPRESSION_THRESHOLD_KEY, threshold}},
      data);
}

void CompileJson2(const std::string& filename, const std::string& compression, const key_values_t& data) {
  Compile<dictionary::Json2DictionaryCompiler>(filename, {{"memory_limit_mb", "10"}, {COMPRESSION_KEY, compression}},
                                               data);
}

dictionary::dictionary_t Load(const std::string& filename) {
  return std::make_shared<dictionary::Dictionary>(filename);
}

const key_values_t kData1 = {
    {"abc", "{\"a\":1}"},
    {"abd", "{\"b\":2}"},
    {"long", "{\"text\":\"" + std::string(200, 'x') + "\",\"numbers\":[1,2,3,4,5,6,7,8,9,10]}"},
    {"string", "\"just a string\""},
    {"float", "{\"f\":1.5}"},
};

const key_values_t kData2 = {
    {"abd", "{\"b\":3}"},
    {"xyz", "[1,2,3]"},
    {"long2", "{\"text\":\"" + std::string(300, 'y') + "\"}"},
};

/** the result of merging kData1 and kData2: the second input overwrites */
key_values_t MergedData() {
  std::map<std::string, std::string> merged;
  for (const auto& data : {kData1, kData2}) {
    for (const auto& [key, value] : data) {
      merged[key] = value;
    }
  }
  return key_values_t(merged.begin(), merged.end());
}

/**
 * Compiles kData1 and kData2 with compile_json, migrates them with the JSON2 segment merger and checks the result is
 * identical to what JsonValueStore2 writes for the merged data.
 */
template <typename CompileJsonT>
void CheckMigration(const CompileJsonT& compile_json, const std::string& target_compression) {
  const key_values_t merged_data = MergedData();
  TempFiles files;
  const std::string json_file_1 = files.New("json1");
  const std::string json_file_2 = files.New("json2");
  const std::string merged_file = files.New("merged");
  const std::string expected_file = files.New("expected");
  compile_json(json_file_1, kData1);
  compile_json(json_file_2, kData2);
  // what JsonValueStore2 writes for the same data
  CompileJson2(expected_file, target_compression, merged_data);

  auto merger = SegmentMergerFactory::CreateJson2SegmentMerger(
      {{"memory_limit_mb", "10"}, {COMPRESSION_KEY, target_compression}});
  merger->Add(json_file_1);
  merger->Add(json_file_2);
  merger->Merge(merged_file);

  const auto properties = dictionary::DictionaryProperties::FromFile(merged_file);
  BOOST_CHECK(properties.GetValueStoreType() == dictionary::fsa::internal::value_store_t::JSON2);
  BOOST_CHECK_EQUAL(4, properties.GetVersion());
  const auto expected_properties = dictionary::DictionaryProperties::FromFile(expected_file);
  BOOST_CHECK_EQUAL(expected_properties.GetValueStoreProperties().GetCompression(),
                    properties.GetValueStoreProperties().GetCompression());
  BOOST_CHECK_EQUAL(expected_properties.GetValueStoreProperties().GetCompressionPrefix(),
                    properties.GetValueStoreProperties().GetCompressionPrefix());
  BOOST_CHECK_EQUAL(merged_data.size(), properties.GetValueStoreProperties().GetNumberOfValues());

  const auto merged = Load(merged_file);
  const auto expected = Load(expected_file);
  for (const auto& [key, value] : merged_data) {
    const auto match = (*merged)[key];
    BOOST_REQUIRE(match);
    BOOST_CHECK_EQUAL(expected->operator[](key)->GetValueAsString(), match->GetValueAsString());
    // byte identical to the values written by JsonValueStore2
    BOOST_CHECK(expected->operator[](key)->GetRawValueAsString() == match->GetRawValueAsString());
  }
  BOOST_CHECK_EQUAL(expected_properties.GetValueStoreProperties().GetSize(),
                    properties.GetValueStoreProperties().GetSize());
}

}  // namespace

BOOST_AUTO_TEST_SUITE(SegmentMergerFactoryTests)

BOOST_AUTO_TEST_CASE(GeneralMergerDoesNotMigrate) {
  TempFiles files;
  const std::string json_file = files.New("json");
  CompileJson(json_file, "", "32", kData1);

  // the general JSON2 merger requires JSON2 inputs
  dictionary::Json2DictionaryMerger merger(keyvi::util::parameters_t{{"memory_limit_mb", "10"}});
  BOOST_CHECK_THROW(merger.Add(json_file), std::invalid_argument);
}

BOOST_AUTO_TEST_CASE(MigrateJsonSegments) {
  // JSON inputs (uncompressed or compressed, all or only large values) x target compression
  for (const std::string json_compression : {"", "raw", "zlib", "snappy", "zstd"}) {
    for (const std::string threshold : {"32", "0"}) {
      for (const std::string target_compression : {"", "zlib", "snappy", "zstd"}) {
        BOOST_TEST_CONTEXT("json compression: " << json_compression << " threshold: " << threshold
                                                << " target: " << target_compression) {
          CheckMigration([&](const std::string& filename,
                             const key_values_t& data) { CompileJson(filename, json_compression, threshold, data); },
                         target_compression);
        }
      }
    }
  }
}

BOOST_AUTO_TEST_CASE(MigrateMergedCompressedJsonSegments) {
  // a merged JSON dictionary does not store its compression, the values are compressed nevertheless
  for (const std::string json_compression : {"zlib", "snappy", "zstd"}) {
    for (const std::string target_compression : {"", "zstd"}) {
      BOOST_TEST_CONTEXT("json compression: " << json_compression << " target: " << target_compression) {
        CheckMigration(
            [&](const std::string& filename, const key_values_t& data) {
              TempFiles files;
              const std::string compiled_file = files.New("compiled");
              CompileJson(compiled_file, json_compression, "0", data);
              dictionary::JsonDictionaryMerger merger(keyvi::util::parameters_t{{"memory_limit_mb", "10"}});
              merger.Add(compiled_file);
              merger.Merge(filename);
              BOOST_REQUIRE_EQUAL(
                  "", dictionary::DictionaryProperties::FromFile(filename).GetValueStoreProperties().GetCompression());
            },
            target_compression);
      }
    }
  }
}

BOOST_AUTO_TEST_CASE(MigrateMixedSegments) {
  TempFiles files;
  const std::string json_file = files.New("json");
  const std::string json2_file = files.New("json2");
  const std::string merged_file = files.New("merged");

  // {"a":1} is in both inputs (different keys), it is stored once
  CompileJson(json_file, "", "32", {{"k1", "{\"a\":1}"}, {"k2", "{\"b\":2}"}});
  CompileJson2(json2_file, "zstd", {{"k3", "{\"a\":1}"}, {"k4", "{\"c\":3}"}});

  // the compression of the JSON2 input determines the output, a requested compression does not apply
  for (const std::string requested_compression : {"", "zstd", "zlib"}) {
    auto merger = SegmentMergerFactory::CreateJson2SegmentMerger(
        {{"memory_limit_mb", "10"}, {COMPRESSION_KEY, requested_compression}});
    merger->Add(json_file);
    merger->Add(json2_file);
    merger->Merge(merged_file);

    // the compression of the JSON2 input
    const auto properties = dictionary::DictionaryProperties::FromFile(merged_file).GetValueStoreProperties();
    BOOST_CHECK_EQUAL("zstd", properties.GetCompression());
    BOOST_CHECK_EQUAL(std::string("\x28\xb5\x2f\xfd", 4), properties.GetCompressionPrefix());
    BOOST_CHECK_EQUAL(4, properties.GetNumberOfValues());
    BOOST_CHECK_EQUAL(3, properties.GetNumberOfUniqueValues());

    const auto merged = Load(merged_file);
    BOOST_CHECK_EQUAL("{\"a\":1}", (*merged)["k1"]->GetValueAsString());
    BOOST_CHECK_EQUAL("{\"b\":2}", (*merged)["k2"]->GetValueAsString());
    BOOST_CHECK_EQUAL("{\"a\":1}", (*merged)["k3"]->GetValueAsString());
    BOOST_CHECK_EQUAL("{\"c\":3}", (*merged)["k4"]->GetValueAsString());
  }
}

BOOST_AUTO_TEST_CASE(MigrateOnlyJson2Segments) {
  TempFiles files;
  const std::string json2_file_1 = files.New("json2-1");
  const std::string json2_file_2 = files.New("json2-2");
  const std::string merged_file = files.New("merged");
  CompileJson2(json2_file_1, "snappy", kData1);
  CompileJson2(json2_file_2, "snappy", kData2);

  // works like the general merger
  auto merger = SegmentMergerFactory::CreateJson2SegmentMerger({{"memory_limit_mb", "10"}});
  merger->Add(json2_file_1);
  merger->Add(json2_file_2);
  merger->Merge(merged_file);

  BOOST_CHECK_EQUAL("snappy",
                    dictionary::DictionaryProperties::FromFile(merged_file).GetValueStoreProperties().GetCompression());
  const auto merged = Load(merged_file);
  for (const auto& [key, value] : MergedData()) {
    BOOST_REQUIRE((*merged)[key]);
  }
  BOOST_CHECK_EQUAL("{\"b\":3}", (*merged)["abd"]->GetValueAsString());
}

BOOST_AUTO_TEST_CASE(NoMigrationInAppendMode) {
  TempFiles files;
  const std::string json_file = files.New("json");
  const std::string json2_file = files.New("json2");
  CompileJson(json_file, "", "32", kData1);
  CompileJson2(json2_file, "", kData2);

  auto merger = SegmentMergerFactory::CreateJson2SegmentMerger({{"memory_limit_mb", "10"}, {MERGE_MODE, MERGE_APPEND}});
  // JSON2 inputs are fine
  merger->Add(json2_file);
  BOOST_CHECK_THROW(merger->Add(json_file), std::invalid_argument);
}

BOOST_AUTO_TEST_CASE(OtherTypesAreNotMigrated) {
  TempFiles files;
  const std::string string_file = files.New("string");
  Compile<dictionary::StringDictionaryCompiler>(string_file, {{"memory_limit_mb", "10"}}, {{"abc", "def"}});

  auto merger = SegmentMergerFactory::CreateJson2SegmentMerger({{"memory_limit_mb", "10"}});
  BOOST_CHECK_THROW(merger->Add(string_file), std::invalid_argument);
}

BOOST_AUTO_TEST_CASE(MigrateIndexSegments) {
  TempFiles files;
  const std::string segment_1 = files.New("segment1");
  const std::string segment_2 = files.New("segment2");
  const std::string json_merged_file = files.New("json-merged");
  const std::string merged_file = files.New("merged");

  // index segments: JSON, no compression
  Compile<dictionary::JsonDictionaryIndexCompiler>(segment_1, {{"memory_limit_mb", "10"}}, kData1);
  Compile<dictionary::JsonDictionaryIndexCompiler>(segment_2, {{"memory_limit_mb", "10"}}, kData2);

  // the index merge today: JSON
  dictionary::JsonDictionaryMerger json_merger(keyvi::util::parameters_t{{"memory_limit_mb", "10"}});
  json_merger.Add(segment_1);
  json_merger.Add(segment_2);
  json_merger.Merge(json_merged_file);

  auto merger = SegmentMergerFactory::CreateJson2SegmentMerger({{"memory_limit_mb", "10"}});
  merger->Add(segment_1);
  merger->Add(segment_2);
  merger->Merge(merged_file);

  const auto json_properties = dictionary::DictionaryProperties::FromFile(json_merged_file).GetValueStoreProperties();
  const auto properties = dictionary::DictionaryProperties::FromFile(merged_file).GetValueStoreProperties();
  BOOST_CHECK_EQUAL("raw", properties.GetCompression());
  // values are copied without the compression code: 1 byte less per value
  BOOST_CHECK_EQUAL(json_properties.GetNumberOfUniqueValues(), properties.GetNumberOfUniqueValues());
  BOOST_CHECK_EQUAL(json_properties.GetSize() - json_properties.GetNumberOfUniqueValues(), properties.GetSize());

  const auto json_merged = Load(json_merged_file);
  const auto merged = Load(merged_file);
  for (const auto& [key, value] : MergedData()) {
    BOOST_REQUIRE((*merged)[key]);
    BOOST_CHECK_EQUAL((*json_merged)[key]->GetValueAsString(), (*merged)[key]->GetValueAsString());
  }

  // a merged JSON segment (no compression recorded) is migrated, too
  BOOST_CHECK(json_properties.GetCompression().empty());
  const std::string migrated_file = files.New("migrated");
  auto migrating_merger = SegmentMergerFactory::CreateJson2SegmentMerger({{"memory_limit_mb", "10"}});
  migrating_merger->Add(json_merged_file);
  migrating_merger->Merge(migrated_file);
  const auto migrated = Load(migrated_file);
  for (const auto& [key, value] : MergedData()) {
    BOOST_CHECK_EQUAL((*json_merged)[key]->GetValueAsString(), (*migrated)[key]->GetValueAsString());
  }
}

BOOST_AUTO_TEST_SUITE_END()

}  // namespace internal
}  // namespace index
}  // namespace keyvi
