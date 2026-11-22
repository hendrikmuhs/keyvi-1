//
// keyvi - A key value store.
//
// Copyright 2015 Hendrik Muhs<hendrik.muhs@gmail.com>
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

/*
 * keyvicompiler.cpp
 *
 *  Created on: May 13, 2014
 *      Author: hendrik
 */

#include <algorithm>
#include <cstddef>
#include <functional>
#include <iostream>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <boost/algorithm/string/split.hpp>
#include <boost/filesystem/directory.hpp>
#include <boost/filesystem/operations.hpp>
#include <boost/program_options.hpp>
#include <boost/program_options/options_description.hpp>
#include <boost/program_options/positional_options.hpp>
#include <boost/program_options/value_semantic.hpp>
#include <boost/program_options/variables_map.hpp>
#include <boost/range/iterator_range_core.hpp>

#include "keyvi/dictionary/dictionary_properties.h"
#include "keyvi/dictionary/dictionary_types.h"
#include "keyvi/dictionary/fsa/internal/constants.h"
#include "keyvi/dictionary/json_formats.h"
#include "keyvi/index/constants.h"
#include "keyvi/index/internal/segment_merger_factory.h"
#include "keyvi/util/configuration.h"

/** Extracts the parameters. */
keyvi::util::parameters_t extract_parameters(const boost::program_options::variables_map& vm) {
  keyvi::util::parameters_t ret;
  for (const auto& v : vm["parameter"].as<std::vector<std::string>>()) {
    std::vector<std::string> key_value;
    boost::split(key_value, v, [](auto&& PH1) { return std::equal_to<char>()(std::forward<decltype(PH1)>(PH1), '='); });
    if (key_value.size() == 2) {
      ret[key_value[0]] = key_value[1];
    } else {
      throw std::invalid_argument("Invalid value store parameter format: " + v);
    }
  }
  return ret;
}

template <typename MergerT>
void Merge(MergerT* merger, const std::vector<std::string>& inputs, const std::string& output_file) {
  for (const auto& f : inputs) {
    merger->Add(f);
  }
  merger->Merge(output_file);
}

/** Merges the inputs with the merger for Type, if the inputs have this type. */
template <keyvi::dictionary::fsa::internal::value_store_t Type>
bool MergeIfType(const keyvi::dictionary::fsa::internal::value_store_t type, const std::vector<std::string>& inputs,
                 const keyvi::util::parameters_t& params, const std::string& output_file) {
  if (type != Type) {
    return false;
  }
  keyvi::dictionary::DictionaryMerger<Type> merger(params);
  Merge(&merger, inputs, output_file);
  return true;
}

/** Returns the name of the JSON format of type, empty if type is not a JSON format. */
std::optional<std::string> JsonFormatNameOf(const keyvi::dictionary::fsa::internal::value_store_t type) {
  try {
    return keyvi::dictionary::JsonFormatName(type);
  } catch (const std::invalid_argument&) {
    return std::nullopt;
  }
}

/** The name of the JSON format of type for error messages. */
std::string JsonFormatDescription(const keyvi::dictionary::fsa::internal::value_store_t type) {
  return JsonFormatNameOf(type).value_or("not a JSON dictionary (value store type " +
                                         std::to_string(static_cast<int>(type)) + ")");
}

/** Returns the JSON format of the inputs, throws if the inputs are not JSON dictionaries of the same format. */
keyvi::dictionary::fsa::internal::value_store_t JsonFormatOfInputs(const std::vector<std::string>& inputs) {
  if (inputs.empty()) {
    return keyvi::dictionary::kDefaultJsonFormat;
  }

  std::vector<keyvi::dictionary::fsa::internal::value_store_t> types;
  types.reserve(inputs.size());
  for (const auto& f : inputs) {
    types.push_back(keyvi::dictionary::DictionaryProperties::FromFile(f).GetValueStoreType());
  }

  const bool same_format = std::all_of(types.begin(), types.end(), [&types](auto type) { return type == types[0]; });
  if (same_format && JsonFormatNameOf(types[0])) {
    return types[0];
  }

  std::string message = "all inputs must be JSON dictionaries of the same format:";
  for (size_t i = 0; i < inputs.size(); ++i) {
    message += "\n  " + inputs[i] + ": " + JsonFormatDescription(types[i]);
  }
  throw std::invalid_argument(message);
}

/** Merges JSON dictionaries in the format of the inputs, all inputs must have the same format. */
template <keyvi::dictionary::fsa::internal::value_store_t... Types>
void MergeJsonDictionaries(const std::vector<std::string>& inputs, const keyvi::util::parameters_t& params,
                           const std::string& output_file, keyvi::dictionary::JsonFormatList<Types...>) {
  const keyvi::dictionary::fsa::internal::value_store_t type = JsonFormatOfInputs(inputs);

  if (!(MergeIfType<Types>(type, inputs, params, output_file) || ...)) {
    throw std::invalid_argument("unsupported JSON format: " + JsonFormatDescription(type));  // GCOVR_EXCL_LINE
  }
}

int Run(int argc, char** argv) {
  std::vector<std::string> input_files;
  std::string output_file;

  boost::program_options::options_description description("keyvi merger options:");

  description.add_options()("help,h", "Display this help message")("version,v", "Display the version number");

  description.add_options()("input-file,i", boost::program_options::value<std::vector<std::string>>(), "input file");
  description.add_options()("output-file,o", boost::program_options::value<std::string>(), "output file");
  description.add_options()("memory-limit,m", boost::program_options::value<std::string>(),
                            "amount of main memory to use");
  description.add_options()("parameter,p",
                            boost::program_options::value<std::vector<std::string>>()
                                ->default_value(std::vector<std::string>(), "EMPTY")
                                ->composing(),
                            "An option; format is -p xxx=yyy");

  // index internal options, not shown in the help
  boost::program_options::options_description hidden("index internal options");
  hidden.add_options()(KEYVIMERGER_INDEX_JSON2_SEGMENTS_OPTION,
                       "merge index segments to JSON2, JSON segments get migrated (used by the index)");

  boost::program_options::options_description all_options;
  all_options.add(description).add(hidden);

  // Declare which options are positional
  boost::program_options::positional_options_description p;
  p.add("input-file", -1);

  boost::program_options::variables_map vm;
  boost::program_options::store(boost::program_options::command_line_parser(argc, argv).options(all_options).run(), vm);
  boost::program_options::notify(vm);

  // parse positional options
  boost::program_options::store(
      boost::program_options::command_line_parser(argc, argv).options(all_options).positional(p).run(), vm);
  boost::program_options::notify(vm);
  if (vm.count("help") != 0U) {
    std::cout << description;
    return 0;
  }

  if ((vm.count("input-file") != 0U) && (vm.count("output-file") != 0U)) {
    input_files = vm["input-file"].as<std::vector<std::string>>();
    output_file = vm["output-file"].as<std::string>();

    std::vector<std::string> inputs;

    for (const auto& f : input_files) {
      if (boost::filesystem::is_directory(f)) {
        for (auto& entry : boost::make_iterator_range(boost::filesystem::directory_iterator(f), {})) {
          if (entry.path().extension() == ".kv") {
            inputs.push_back(entry.path().string());
          }
        }
      } else {
        inputs.push_back(f);
      }
    }

    keyvi::util::parameters_t params = extract_parameters(vm);
    if (vm.count("memory-limit") != 0U) {
      params[MEMORY_LIMIT_KEY] = vm["memory-limit"].as<std::string>();
    }

    if (vm.count(KEYVIMERGER_INDEX_JSON2_SEGMENTS_OPTION) != 0U) {
      auto merger = keyvi::index::internal::SegmentMergerFactory::CreateJson2SegmentMerger(params);
      Merge(merger.get(), inputs, output_file);
    } else {
      // the format (e.g. JSON or JSON2) of the inputs
      MergeJsonDictionaries(inputs, params, output_file, keyvi::dictionary::JsonFormats());
    }

  } else {
    std::cout << "ERROR: arguments wrong or missing." << '\n' << '\n';
    std::cout << description;
    return 1;
  }

  return 0;
}

int main(int argc, char** argv) {
  try {
    return Run(argc, argv);
  } catch (const std::exception& e) {
    std::cerr << "ERROR: " << e.what() << '\n';
    return 1;
  }
}
