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

#ifndef KEYVI_DICTIONARY_JSON_FORMATS_H_
#define KEYVI_DICTIONARY_JSON_FORMATS_H_

#include <stdexcept>
#include <string>

#include "keyvi/dictionary/fsa/internal/value_store_types.h"
#include "keyvi/util/configuration.h"

namespace keyvi {
namespace dictionary {

/**
 * The formats (value store types) of JSON dictionaries.
 *
 * A JSON dictionary can be written in different formats, chosen by name, e.g. with the parameter "value_store".
 * To add a format: add a JsonFormat specialization and add the type to JsonFormats.
 */

static const char VALUE_STORE_KEY[] = "value_store";

template <fsa::internal::value_store_t... Types>
struct JsonFormatList {};

template <fsa::internal::value_store_t Type>
struct JsonFormat;

template <>
struct JsonFormat<fsa::internal::value_store_t::JSON> {
  static constexpr const char* kName = "json";
};

template <>
struct JsonFormat<fsa::internal::value_store_t::JSON2> {
  static constexpr const char* kName = "json2";
};

/** All JSON formats */
using JsonFormats = JsonFormatList<fsa::internal::value_store_t::JSON, fsa::internal::value_store_t::JSON2>;

/** The format written by default */
static constexpr fsa::internal::value_store_t kDefaultJsonFormat = fsa::internal::value_store_t::JSON;

namespace detail {
template <fsa::internal::value_store_t... Types>
bool JsonFormatFromName(const std::string& name, fsa::internal::value_store_t* type, JsonFormatList<Types...>) {
  return ((name == JsonFormat<Types>::kName ? (*type = Types, true) : false) || ...);
}

template <fsa::internal::value_store_t... Types>
const char* JsonFormatName(const fsa::internal::value_store_t type, JsonFormatList<Types...>) {
  const char* name = nullptr;
  (void)((type == Types ? (name = JsonFormat<Types>::kName, true) : false) || ...);
  return name;
}
}  // namespace detail

/** Returns the JSON format with the given name, throws std::invalid_argument for unknown names. */
inline fsa::internal::value_store_t JsonFormatFromName(const std::string& name) {
  fsa::internal::value_store_t type;
  if (!detail::JsonFormatFromName(name, &type, JsonFormats())) {
    throw std::invalid_argument("unknown " + std::string(VALUE_STORE_KEY) + ": " + name);
  }
  return type;
}

/** Returns the name of the JSON format, throws std::invalid_argument if it is not a JSON format. */
inline std::string JsonFormatName(const fsa::internal::value_store_t type) {
  const char* name = detail::JsonFormatName(type, JsonFormats());
  if (name == nullptr) {
    throw std::invalid_argument("not a JSON format: " + std::to_string(static_cast<int>(type)));
  }
  return name;
}

/**
 * Returns the JSON format requested in params ("value_store", default: kDefaultJsonFormat).
 *
 * Throws std::invalid_argument for unknown formats. Parameters that do not apply to the format are ignored
 * (e.g. compression_threshold for json2, which compresses every value).
 */
inline fsa::internal::value_store_t JsonFormatFromParams(const keyvi::util::parameters_t& params) {
  const auto it = params.find(VALUE_STORE_KEY);
  return it == params.end() ? kDefaultJsonFormat : JsonFormatFromName(it->second);
}

} /* namespace dictionary */
} /* namespace keyvi */

#endif  // KEYVI_DICTIONARY_JSON_FORMATS_H_
