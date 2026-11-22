/* keyvi - A key value store.
 *
 * Copyright 2026 Hendrik Muhs<hendrik.muhs@gmail.com>
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * json_value_store2.h
 *
 * Value store for JSON values, the successor of JsonValueStore (based on json_value_store.h).
 */

#ifndef KEYVI_DICTIONARY_FSA_INTERNAL_JSON_VALUE_STORE2_H_
#define KEYVI_DICTIONARY_FSA_INTERNAL_JSON_VALUE_STORE2_H_

#include <algorithm>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "keyvi/dictionary/fsa/internal/intrinsics.h"
#if defined(KEYVI_SSE42)
#define RAPIDJSON_SSE42
#endif

#include <boost/functional/hash.hpp>
#include <boost/lexical_cast.hpp>

#include "keyvi/compression/compression_selector.h"
#include "keyvi/compression/compression_strategy.h"
#include "keyvi/dictionary/dictionary_properties.h"
#include "keyvi/dictionary/fsa/internal/constants.h"
#include "keyvi/dictionary/fsa/internal/ivalue_store.h"
#include "keyvi/dictionary/fsa/internal/lru_generation_cache.h"
#include "keyvi/dictionary/fsa/internal/memory_map_flags.h"
#include "keyvi/dictionary/fsa/internal/memory_map_manager.h"
#include "keyvi/dictionary/fsa/internal/value_store_append_merge.h"
#include "keyvi/dictionary/fsa/internal/value_store_persistence.h"
#include "keyvi/dictionary/fsa/internal/value_store_properties.h"
#include "keyvi/dictionary/fsa/internal/value_store_types.h"
#include "keyvi/util/configuration.h"
#include "keyvi/util/json_value.h"
#include "msgpack.hpp"

// #define ENABLE_TRACING
#include "keyvi/dictionary/util/trace.h"

namespace keyvi {
namespace dictionary {
namespace fsa {
namespace internal {

/**
 * JsonValueStore2 stores the compression once for all values, so values are stored without the framing of the
 * compression format. The value store properties contain the user facing name of the compression:
 *
 * - "zlib": raw deflate (ZLIB_DEFLATE), no zlib header and checksum
 * - "zstd": zstd without the magic number (ZSTD_MAGICLESS), the magic number is stored once as compression prefix
 *   (see ValueStoreProperties::GetCompressionPrefix)
 */
static const char JSON2_ZLIB_COMPRESSION_NAME[] = "zlib";
static const char JSON2_ZSTD_COMPRESSION_NAME[] = "zstd";

// value store type JSON2 requires file version 4, older readers fail on the version check instead of the type
static constexpr uint64_t JSON2_FILE_VERSION_MIN = 4;

/** Maps the stored compression name of JsonValueStore2 to the compression algorithm of the stored values. */
inline compression::CompressionAlgorithm Json2CompressionAlgorithm(const std::string& name) {
  if (name == JSON2_ZLIB_COMPRESSION_NAME) {
    return compression::CompressionAlgorithm::ZLIB_DEFLATE;
  }
  if (name == JSON2_ZSTD_COMPRESSION_NAME) {
    return compression::CompressionAlgorithm::ZSTD_MAGICLESS;
  }

  const compression::CompressionAlgorithm algorithm = compression::compression_algorithm_by_name(name);
  // internal names, not part of the format
  if (algorithm == compression::CompressionAlgorithm::ZLIB_DEFLATE ||
      algorithm == compression::CompressionAlgorithm::ZSTD_MAGICLESS) {
    throw std::invalid_argument("invalid compression for JsonValueStore2: " + name);
  }
  if (algorithm == compression::CompressionAlgorithm::ZSTD_DICT_COMPRESSION) {
    throw std::invalid_argument("compression " + name + " is not supported by JsonValueStore2");
  }
  return algorithm;
}

/**
 * Creates the compressor for JsonValueStore2 by its user facing name (e.g. "zlib", "zstd").
 *
 * @param name the compression name as given by the user
 * @param stored_name the name to store in the value store properties
 */
inline compression::compression_strategy_t CreateJson2Compressor(const std::string& name, std::string* stored_name) {
  compression::compression_strategy_t compressor(compression::compression_strategy(name));
  *stored_name = compressor->name();

  // the compression is stored once for all values, so the format's own framing is not needed:
  // zlib: header and checksum, zstd: magic number (stored as compression prefix)
  if (*stored_name == JSON2_ZLIB_COMPRESSION_NAME) {
    return std::make_unique<compression::ZlibDeflateCompressionStrategy>();
  }
  if (*stored_name == JSON2_ZSTD_COMPRESSION_NAME) {
    return std::make_unique<compression::ZstdMagiclessCompressionStrategy>();
  }
  return compressor;
}

class JsonValueStoreBase2 {
 public:
  using value_t = std::string;
  static const std::string no_value;
  static const bool inner_weight = false;

  JsonValueStoreBase2() {}

  JsonValueStoreBase2& operator=(JsonValueStoreBase2 const&) = delete;
  JsonValueStoreBase2(const JsonValueStoreBase2& that) = delete;

  uint32_t GetWeightValue(value_t value) const { return 0; }

  uint32_t GetMergeWeight(uint64_t fsa_value) { return 0; }

  uint64_t AddValue(const value_t& value, bool* no_minimization) { return 0; }

  static value_store_t GetValueStoreType() { return value_store_t::JSON2; }

 protected:
  size_t number_of_values_ = 0;
  size_t number_of_unique_values_ = 0;
  size_t values_buffer_size_ = 0;

  // compression used by all input files when merging, all inputs must use the same one
  std::string compression_;
  std::string compression_prefix_;
  bool compression_set_ = false;

  /**
   * Register the compression of an input file for merging, throws if it differs from
   * the compression of the files registered before.
   */
  void CheckCompression(const std::string& file_name, const ValueStoreProperties& properties) {
    // files without a compression property are uncompressed
    const std::string compression = properties.GetCompression().empty() ? "raw" : properties.GetCompression();

    if (!compression_set_) {
      compression_ = compression;
      compression_prefix_ = properties.GetCompressionPrefix();
      compression_set_ = true;
      return;
    }

    if (compression != compression_ || properties.GetCompressionPrefix() != compression_prefix_) {
      // same name: the prefixes differ, show them
      const bool show_prefix = compression == compression_;
      throw std::invalid_argument("Dictionaries must use the same compression, " + file_name + " uses " +
                                  DescribeCompression(compression, properties.GetCompressionPrefix(), show_prefix) +
                                  ", expected " + DescribeCompression(compression_, compression_prefix_, show_prefix));
    }
  }

  static std::string DescribeCompression(const std::string& compression, const std::string& prefix,
                                         const bool show_prefix) {
    if (!show_prefix) {
      return compression;
    }
    return compression + " (prefix " + (prefix.empty() ? "none" : ValueStoreProperties::ToHex(prefix)) + ")";
  }
};

class JsonValueStoreMinimizationBase2 : public JsonValueStoreBase2 {
 public:
  explicit JsonValueStoreMinimizationBase2(const keyvi::util::parameters_t& parameters)
      : hash_(keyvi::util::mapGetMemory(parameters, MEMORY_LIMIT_KEY, DEFAULT_MEMORY_LIMIT_VALUE_STORE)) {
    temporary_directory_ = keyvi::util::mapGetTemporaryPath(parameters);

    temporary_directory_ /= boost::filesystem::unique_path("dictionary-fsa-json_value_store2-%%%%-%%%%-%%%%-%%%%");
    boost::filesystem::create_directory(temporary_directory_);
    // use memory limit as an indicator for the external memory chunksize
    const size_t external_memory_chunk_size =
        keyvi::util::mapGetMemory(parameters, MEMORY_LIMIT_KEY, DEFAULT_MEMORY_LIMIT_VALUE_STORE);

    TRACE("External Memory chunk size: %d", external_memory_chunk_size);

    values_extern_.reset(
        new MemoryMapManager(external_memory_chunk_size, temporary_directory_, "json_values_filebuffer"));
  }

  ~JsonValueStoreMinimizationBase2() { boost::filesystem::remove_all(temporary_directory_); }

  /**
   * Close the value store, so no more updates;
   */
  void CloseFeeding() {
    values_extern_->Persist();
    // free up memory from hashtable
    hash_.Clear();
  }

 protected:
  boost::filesystem::path temporary_directory_;
  std::unique_ptr<MemoryMapManager> values_extern_;
  LeastRecentlyUsedGenerationsCache<RawPointer<>> hash_;
};

/**
 * Value store where the value is a json object.
 */
class JsonValueStore2 final : public JsonValueStoreMinimizationBase2 {
 public:
  explicit JsonValueStore2(const keyvi::util::parameters_t& parameters = keyvi::util::parameters_t())
      : JsonValueStoreMinimizationBase2(parameters) {
    std::string compressor = keyvi::util::mapGet<std::string>(parameters, COMPRESSION_KEY, {});
    minimize_ = keyvi::util::mapGetBool(parameters, MINIMIZATION_KEY, true);
    std::string float_mode = keyvi::util::mapGet<std::string>(parameters, SINGLE_PRECISION_FLOAT_KEY, {});

    if (float_mode == "single") {
      single_precision_float_ = true;
    }

    // stored with the user facing name, see Json2CompressionAlgorithm
    compressor_ = CreateJson2Compressor(compressor, &compression_name_);
  }

  /**
   * Simple implementation of a value store for json values:
   * every value is encoded as msgpack and compressed with the single configured compressor.
   *
   * The compression is stored once in the value store properties, values are stored without
   * the compression code prefix.
   */
  uint64_t AddValue(const value_t& value, bool* no_minimization) {
    msgpack_buffer_.clear();
    keyvi::util::JsonStringToMsgPack(value, &msgpack_buffer_, single_precision_float_);
    compressor_->Compress(&string_buffer_, msgpack_buffer_.data(), msgpack_buffer_.size());

    ++number_of_values_;

    if (!minimize_) {
      TRACE("Minimization is turned off.");
      *no_minimization = true;
      return CreateNewValue();
    }

    const RawPointerForCompare<MemoryMapManager> stp(string_buffer_.data(), string_buffer_.size(),
                                                     values_extern_.get());
    const RawPointer<> p = hash_.Get(stp);

    if (!p.IsEmpty()) {
      // found the same value again, minimize
      TRACE("Minimized value");
      return p.GetOffset();
    }  // else persist string value

    *no_minimization = true;
    TRACE("New unique value");
    ++number_of_unique_values_;

    uint64_t pt = CreateNewValue();

    TRACE("add value to hash at %d, length %d", pt, string_buffer_.size());
    hash_.Add(RawPointer<>(pt, stp.GetHashcode(), string_buffer_.size()));

    return pt;
  }

  void Write(std::ostream& stream) {
    ValueStoreProperties properties(0, values_buffer_size_, number_of_values_, number_of_unique_values_,
                                    compression_name_, compressor_->GetFramePrefix());

    properties.WriteAsJsonV2(stream);
    TRACE("Wrote JSON header, stream at %d", stream.tellp());

    values_extern_->Write(stream, values_buffer_size_);
  }

  uint64_t GetFileVersionMin() const { return std::max(JSON2_FILE_VERSION_MIN, compressor_->GetFileVersionMin()); }

 private:
  // the one and only compressor used for all values
  std::unique_ptr<compression::CompressionStrategy> compressor_;
  // the name of the compression stored in the value store properties
  std::string compression_name_;
  bool single_precision_float_ = false;
  bool minimize_ = true;

  compression::buffer_t string_buffer_;
  msgpack::sbuffer msgpack_buffer_;

 private:
  uint64_t CreateNewValue() {
    uint64_t pt = static_cast<uint64_t>(values_buffer_size_);
    size_t length;

    keyvi::util::encodeVarInt(string_buffer_.size(), values_extern_.get(), &length);
    values_buffer_size_ += length;
    values_extern_->Append(reinterpret_cast<const void*>(string_buffer_.data()), string_buffer_.size());
    values_buffer_size_ += string_buffer_.size();

    return pt;
  }
};

/**
 * Merger for JsonValueStore2.
 *
 * Can migrate inputs of type JSON (JsonValueStore) to JSON2 (see ValueStoreMigration, index segments only).
 * Every JSON value carries its compression code, compressed values are decompressed and compressed with the
 * compression of the output.
 */
class JsonValueStoreMerge2 final : public JsonValueStoreMinimizationBase2 {
 public:
  // see DictionaryMerger and ValueStoreMigration
  static constexpr bool kSupportsMigration = true;
  static bool CanMigrateFrom(const value_store_t input_type) { return input_type == value_store_t::JSON; }

  explicit JsonValueStoreMerge2(const keyvi::util::parameters_t& parameters = keyvi::util::parameters_t())
      : JsonValueStoreMinimizationBase2(parameters) {}
  explicit JsonValueStoreMerge2(const std::vector<std::string>& inputFiles,
                                const keyvi::util::parameters_t& parameters = keyvi::util::parameters_t())
      : JsonValueStoreMinimizationBase2(parameters) {
    bool migrate = false;
    for (const auto& file_name : inputFiles) {
      const DictionaryProperties dictionary_properties = DictionaryProperties::FromFile(file_name);
      input_types_.push_back(dictionary_properties.GetValueStoreType());
      if (input_types_.back() == value_store_t::JSON2) {
        CheckCompression(file_name, dictionary_properties.GetValueStoreProperties());
      } else if (CanMigrateFrom(input_types_.back())) {
        // the compression of JSON values is not checked here: the compression property is not reliable (e.g. a
        // merged JSON dictionary does not set it), the compression code of every value is used instead
        migrate = true;
      } else {
        throw std::invalid_argument("Dictionaries must have the same type.");
      }
      file_version_min_ = std::max(file_version_min_, dictionary_properties.GetVersion());
    }

    if (migrate) {
      InitMigration(keyvi::util::mapGet<std::string>(parameters, COMPRESSION_KEY, {}));
    }
  }

  /**
   * Add a value of the input with the given index, migrates the value if the input is not of type JSON2.
   */
  uint64_t AddValueMerge(size_t input_index, const char* payload, uint64_t fsa_value, bool* no_minimization) {
    if (input_types_[input_index] == value_store_t::JSON2) {
      return AddValueMerge(payload, fsa_value, no_minimization);
    }
    return AddMigratedValueMerge(payload, fsa_value, no_minimization);
  }

  uint64_t AddValueMerge(const char* payload, uint64_t fsa_value, bool* no_minimization) {
    ++number_of_values_;
    size_t buffer_size;

    const char* full_buf = payload + fsa_value;
    const char* buf_ptr = keyvi::util::decodeVarIntString(full_buf, &buffer_size);

    const RawPointerForCompare<MemoryMapManager> stp(buf_ptr, buffer_size, values_extern_.get());
    const RawPointer<> p = hash_.Get(stp);

    if (!p.IsEmpty()) {
      // found the same value again, minimize
      TRACE("Minimized value");
      return p.GetOffset();
    }  // else persist string value

    *no_minimization = true;
    TRACE("New unique value");
    ++number_of_unique_values_;

    uint64_t pt = static_cast<uint64_t>(values_buffer_size_);
    size_t full_buf_size = (buf_ptr - full_buf) + buffer_size;

    values_extern_->Append(reinterpret_cast<const void*>(full_buf), full_buf_size);
    values_buffer_size_ += full_buf_size;

    hash_.Add(RawPointer<>(pt, stp.GetHashcode(), buffer_size));

    return pt;
  }

  void Write(std::ostream& stream) {
    ValueStoreProperties properties(0, values_buffer_size_, number_of_values_, number_of_unique_values_, compression_,
                                    compression_prefix_);

    properties.WriteAsJsonV2(stream);
    TRACE("Wrote JSON header, stream at %d", stream.tellp());

    values_extern_->Write(stream, values_buffer_size_);
  }

  uint64_t GetFileVersionMin() const {
    return compressor_ ? std::max(file_version_min_, compressor_->GetFileVersionMin()) : file_version_min_;
  }

 private:
  uint64_t file_version_min_ = JSON2_FILE_VERSION_MIN;
  std::vector<value_store_t> input_types_;

  // migration only: the compressor and compression of the output
  compression::compression_strategy_t compressor_;
  compression::CompressionAlgorithm target_algorithm_ = compression::CompressionAlgorithm::NO_COMPRESSION;
  compression::buffer_t string_buffer_;

  /**
   * Set the compression of the output: the compression of the JSON2 inputs, or, if all inputs get migrated, the
   * requested compression. With JSON2 inputs the requested compression does not apply and is ignored.
   */
  void InitMigration(const std::string& requested_compression) {
    std::string stored_name;
    if (compression_set_) {
      compressor_ = CreateJson2Compressor(compression_, &stored_name);
      // the stored values get copied, values of migrated inputs must use the same frame prefix
      if (!compression_prefix_.empty() && compression_prefix_ != compressor_->GetFramePrefix()) {
        throw std::invalid_argument("can not migrate to compression " + compression_ + " with a different prefix");
      }
    } else {
      compressor_ = CreateJson2Compressor(requested_compression, &stored_name);
      compression_ = stored_name;
      compression_set_ = true;
    }
    compression_prefix_ = compressor_->GetFramePrefix();
    target_algorithm_ = Json2CompressionAlgorithm(compression_);
  }

  /**
   * Add a value of a JsonValueStore (JSON) input: [varint length][compression code][compressed msgpack]
   */
  uint64_t AddMigratedValueMerge(const char* payload, uint64_t fsa_value, bool* no_minimization) {
    ++number_of_values_;
    size_t value_size;
    // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    const char* value_ptr = keyvi::util::decodeVarIntString(payload + fsa_value, &value_size);
    MigrateValue(value_ptr, value_size);

    const RawPointerForCompare<MemoryMapManager> stp(string_buffer_.data(), string_buffer_.size(),
                                                     values_extern_.get());
    const RawPointer<> p = hash_.Get(stp);

    if (!p.IsEmpty()) {
      // found the same value again, minimize
      TRACE("Minimized value");
      return p.GetOffset();
    }

    *no_minimization = true;
    ++number_of_unique_values_;

    const uint64_t pt = static_cast<uint64_t>(values_buffer_size_);
    size_t length;
    keyvi::util::encodeVarInt(string_buffer_.size(), values_extern_.get(), &length);
    values_buffer_size_ += length;
    values_extern_->Append(reinterpret_cast<const void*>(string_buffer_.data()), string_buffer_.size());
    values_buffer_size_ += string_buffer_.size();

    hash_.Add(RawPointer<>(pt, stp.GetHashcode(), string_buffer_.size()));
    return pt;
  }

  /**
   * Convert a JsonValueStore value ([compression code][compressed msgpack]) into the JSON2 format of the output in
   * string_buffer_: the msgpack value without compression code, compressed with the target compression (if any).
   */
  void MigrateValue(const char* value_ptr, const size_t value_size) {
    if (value_size == 0) {
      throw std::invalid_argument("migration failed: JSON value without compression code");
    }

    if (static_cast<compression::CompressionAlgorithm>(value_ptr[0]) ==
        compression::CompressionAlgorithm::NO_COMPRESSION) {
      // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
      StoreMigratedValue(value_ptr + 1, value_size - 1);
      return;
    }

    // compressed (e.g. above the compression threshold): decompress and compress with the target compression
    const std::string msgpacked_value = compression::decompress(value_ptr, value_size);
    StoreMigratedValue(msgpacked_value.data(), msgpacked_value.size());
  }

  /** Store the msgpack value in string_buffer_, compressed with the target compression (if any). */
  void StoreMigratedValue(const char* data, const size_t data_size) {
    if (target_algorithm_ == compression::CompressionAlgorithm::NO_COMPRESSION) {
      // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
      string_buffer_.assign(data, data + data_size);
      return;
    }
    compressor_->Compress(&string_buffer_, data, data_size);
  }
};

class JsonValueStoreAppendMerge2 final : public JsonValueStoreBase2 {
 public:
  explicit JsonValueStoreAppendMerge2(const keyvi::util::parameters_t& parameters = keyvi::util::parameters_t()) {}

  explicit JsonValueStoreAppendMerge2(const std::vector<std::string>& inputFiles,
                                      const keyvi::util::parameters_t& parameters = keyvi::util::parameters_t())
      : input_files_(inputFiles), offsets_() {
    for (const auto& file_name : inputFiles) {
      properties_.push_back(DictionaryProperties::FromFile(file_name));
      CheckCompression(file_name, properties_.back().GetValueStoreProperties());

      offsets_.push_back(values_buffer_size_);
      number_of_values_ += properties_.back().GetValueStoreProperties().GetNumberOfValues();
      number_of_unique_values_ += properties_.back().GetValueStoreProperties().GetNumberOfUniqueValues();
      values_buffer_size_ += properties_.back().GetValueStoreProperties().GetSize();
      file_version_min_ = std::max(file_version_min_, properties_.back().GetVersion());
    }
  }

  uint64_t AddValueAppendMerge(size_t fileIndex, uint64_t oldIndex) const { return offsets_[fileIndex] + oldIndex; }

  void CloseFeeding() {}

  void Write(std::ostream& stream) {
    ValueStoreProperties properties(0, values_buffer_size_, number_of_values_, number_of_unique_values_, compression_,
                                    compression_prefix_);

    properties.WriteAsJsonV2(stream);
    TRACE("Wrote JSON header, stream at %d", stream.tellp());

    for (size_t i = 0; i < input_files_.size(); ++i) {
      CopyValueStorePayload(input_files_[i], properties_[i].GetValueStoreProperties(), &stream);
    }
  }

  uint64_t GetFileVersionMin() const { return file_version_min_; }

 private:
  std::vector<std::string> input_files_;
  std::vector<DictionaryProperties> properties_;
  std::vector<size_t> offsets_;
  uint64_t file_version_min_ = JSON2_FILE_VERSION_MIN;
};

class JsonValueStoreReader2 final : public IValueStoreReader {
 public:
  using IValueStoreReader::IValueStoreReader;

  JsonValueStoreReader2(boost::interprocess::file_mapping* file_mapping, const ValueStoreProperties& properties,
                        loading_strategy_types loading_strategy = loading_strategy_types::lazy)
      : IValueStoreReader(file_mapping, properties),
        compression_algorithm_(Json2CompressionAlgorithm(properties.GetCompression())),
        decompressor_(compression::decompressor_by_code(compression_algorithm_)),
        compression_prefix_(properties.GetCompressionPrefix()) {
    TRACE("JsonValueStoreReader2 construct");

    if (!compression_prefix_.empty()) {
      if (compression_algorithm_ != compression::CompressionAlgorithm::ZSTD_MAGICLESS) {
        throw std::invalid_argument("unsupported compression prefix for compression " + properties.GetCompression());
      }
      // shortcut: the prefix is the zstd1 magic number, the magicless decoder can be used directly,
      // otherwise (e.g. a different frame format) prepend the stored prefix and use a standard zstd decoder
      decompress_with_prefix_ = compression_prefix_ != compression::ZstdMagiclessCompressionStrategy::FramePrefix();
    }

    const boost::interprocess::map_options_t map_options =
        internal::MemoryMapFlags::ValuesGetMemoryMapOptions(loading_strategy);

    strings_region_ = new boost::interprocess::mapped_region(
        *file_mapping, boost::interprocess::read_only, properties.GetOffset(), properties.GetSize(), 0, map_options);

    const auto advise = internal::MemoryMapFlags::ValuesGetMemoryMapAdvices(loading_strategy);

    strings_region_->advise(advise);

    strings_ = (const char*)strings_region_->get_address();
  }

  ~JsonValueStoreReader2() { delete strings_region_; }

  value_store_t GetValueStoreType() const override { return value_store_t::JSON2; }

  attributes_t GetValueAsAttributeVector(uint64_t fsa_value) const override {
    attributes_t attributes(new attributes_raw_t());

    (*attributes)["value"] = GetRawValueAsString(fsa_value);
    return attributes;
  }

  /**
   * Returns the value in the same format as JsonValueStore: prefixed with the compression code,
   * so that it can be decoded without knowing the value store (e.g. by Match).
   *
   * Raw values are passed around (e.g. serialized matches), for zstd a standard zstd value is returned,
   * which can be decoded by older versions, too.
   */
  std::string GetRawValueAsString(uint64_t fsa_value) const override {
    size_t value_size = 0;
    const char* value_ptr = keyvi::util::decodeVarIntString(
        strings_ + fsa_value, &value_size);  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

    std::string raw_value;
    if (compression_algorithm_ == compression::CompressionAlgorithm::ZSTD_MAGICLESS) {
      // complete the zstd frame with the prefix
      const std::string& prefix = ZstdFramePrefix();
      raw_value.reserve(value_size + prefix.size() + 1);
      raw_value.push_back(static_cast<char>(compression::CompressionAlgorithm::ZSTD_COMPRESSION));
      raw_value.append(prefix);
    } else {
      raw_value.reserve(value_size + 1);
      raw_value.push_back(static_cast<char>(compression_algorithm_));
    }
    raw_value.append(value_ptr, value_size);
    return raw_value;
  }

  std::string GetMsgPackedValueAsString(uint64_t fsa_value,
                                        const compression::CompressionAlgorithm compression_algorithm =
                                            compression::CompressionAlgorithm::NO_COMPRESSION) const override {
    size_t value_size;
    const char* value_ptr = keyvi::util::decodeVarIntString(
        strings_ + fsa_value, &value_size);  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

    if (compression_algorithm == compression_algorithm_ && !decompress_with_prefix_) {
      return std::string(value_ptr, value_size);
    }

    // a complete zstd frame: prepend the prefix, no need to recompress
    if (compression_algorithm == compression::CompressionAlgorithm::ZSTD_COMPRESSION &&
        compression_algorithm_ == compression::CompressionAlgorithm::ZSTD_MAGICLESS) {
      const std::string& prefix = ZstdFramePrefix();
      std::string frame;
      frame.reserve(prefix.size() + value_size);
      frame.append(prefix).append(value_ptr, value_size);
      return frame;
    }

    // stored uncompressed: compress directly from the mapped value, no need for an intermediate copy
    if (compression_algorithm_ == compression::CompressionAlgorithm::NO_COMPRESSION) {
      return compression::cached_compression_strategy_by_code(compression_algorithm)->Compress(value_ptr, value_size);
    }

    // not const: allows to move (or elide) it on return
    std::string msgpacked_value = Decompress(value_ptr, value_size);

    if (compression_algorithm == compression::CompressionAlgorithm::NO_COMPRESSION) {
      return msgpacked_value;
    }

    // recompress
    return compression::cached_compression_strategy_by_code(compression_algorithm)->Compress(msgpacked_value);
  }

  std::string GetValueAsString(uint64_t fsa_value) const override {
    TRACE("JsonValueStoreReader2 GetValueAsString");
    size_t value_size = 0;
    const char* value_ptr = keyvi::util::decodeVarIntString(
        strings_ + fsa_value, &value_size);  // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

    if (compression_algorithm_ == compression::CompressionAlgorithm::NO_COMPRESSION) {
      return keyvi::util::MsgpackToJson(value_ptr, value_size);
    }

    const std::string msgpacked_value = Decompress(value_ptr, value_size);
    return keyvi::util::MsgpackToJson(msgpacked_value.data(), msgpacked_value.size());
  }

 private:
  boost::interprocess::mapped_region* strings_region_;
  const char* strings_;
  // all values use the same compression, stored in the value store properties
  const compression::CompressionAlgorithm compression_algorithm_;
  const compression::decompress_func_t decompressor_;
  // bytes left out at the start of every value, see ValueStoreProperties::GetCompressionPrefix
  const std::string compression_prefix_;
  // true if the prefix must be prepended for decompression, false if the shortcut (decompressor_) can be used
  bool decompress_with_prefix_ = false;
  // the frame prefix for zstd: the stored one or, if not stored, the zstd magic number
  const std::string zstd_magic_ = compression::ZstdMagiclessCompressionStrategy::FramePrefix();

  const std::string& ZstdFramePrefix() const { return decompress_with_prefix_ ? compression_prefix_ : zstd_magic_; }

  std::string Decompress(const char* value_ptr, const size_t value_size) const {
    if (decompress_with_prefix_) {
      return compression::ZstdCompressionStrategy::DoDecompressWithPrefix(compression_prefix_, value_ptr, value_size);
    }
    return decompressor_(value_ptr, value_size);
  }

  const char* GetValueStorePayload() const override { return strings_; }
};

template <>
struct ValueStoreComponents<value_store_t::JSON2> {
  using value_store_writer_t = JsonValueStore2;
  using value_store_reader_t = JsonValueStoreReader2;
  using value_store_merger_t = JsonValueStoreMerge2;
  using value_store_append_merger_t = JsonValueStoreAppendMerge2;
};

} /* namespace internal */
} /* namespace fsa */
} /* namespace dictionary */
} /* namespace keyvi */

#endif  // KEYVI_DICTIONARY_FSA_INTERNAL_JSON_VALUE_STORE2_H_
