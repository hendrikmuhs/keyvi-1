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

#include <cstdio>
#include <cstdlib>
#include <string>
#include <utility>
#include <vector>

#include <boost/asio/buffer.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/readable_pipe.hpp>
#include <boost/filesystem.hpp>
#include <boost/process/v2/process.hpp>
#include <boost/process/v2/stdio.hpp>
#include <boost/test/unit_test.hpp>

#include "keyvi/dictionary/dictionary.h"
#include "keyvi/dictionary/dictionary_properties.h"
#include "keyvi/dictionary/dictionary_types.h"
#include "keyvi/index/constants.h"

namespace keyvi {
namespace bin {

namespace {

using dictionary::fsa::internal::value_store_t;

/** runs keyvimerger with the given arguments, returns the exit code and the error output */
std::pair<int, std::string> RunKeyviMergerWithErrors(const std::vector<std::string>& args) {
  boost::filesystem::path path{std::getenv("KEYVI_UNITTEST_BASEPATH")};
  path /= DEFAULT_KEYVIMERGER_BIN;
  BOOST_REQUIRE(boost::filesystem::is_regular_file(path));

  boost::asio::io_context ctx;
  boost::asio::readable_pipe error_pipe(ctx);
  boost::process::v2::process process(ctx, path.string(), args,
                                      boost::process::v2::process_stdio{nullptr, nullptr, error_pipe});
  std::string errors;
  boost::system::error_code ec;  // EOF once the process exits
  boost::asio::read(error_pipe, boost::asio::dynamic_buffer(errors), ec);
  return {process.wait(), errors};
}

/** runs keyvimerger with the given arguments, returns the exit code */
int RunKeyviMerger(const std::vector<std::string>& args) {
  return RunKeyviMergerWithErrors(args).first;
}

/** checks that keyvimerger fails and reports all of expected_errors */
void CheckKeyviMergerFails(const std::vector<std::string>& args, const std::vector<std::string>& expected_errors) {
  const auto [exit_code, errors] = RunKeyviMergerWithErrors(args);
  BOOST_CHECK_EQUAL(1, exit_code);
  for (const auto& expected : expected_errors) {
    BOOST_CHECK_MESSAGE(errors.find(expected) != std::string::npos, "missing '" << expected << "' in: " << errors);
  }
}

struct TempDir {
  boost::filesystem::path path =
      boost::filesystem::temp_directory_path() / boost::filesystem::unique_path("keyvimerger-test-%%%%-%%%%-%%%%");
  TempDir() { boost::filesystem::create_directory(path); }
  ~TempDir() { boost::filesystem::remove_all(path); }
  std::string File(const std::string& name) const { return (path / name).string(); }
};

template <typename CompilerT>
std::string Compile(const TempDir& dir, const std::string& name,
                    const std::vector<std::pair<std::string, std::string>>& data) {
  CompilerT compiler(keyvi::util::parameters_t{{"memory_limit_mb", "10"}});
  for (const auto& [key, value] : data) {
    compiler.Add(key, value);
  }
  compiler.Compile();
  const std::string filename = dir.File(name);
  compiler.WriteToFile(filename);
  return filename;
}

value_store_t ValueStoreType(const std::string& filename) {
  return dictionary::DictionaryProperties::FromFile(filename).GetValueStoreType();
}

template <typename CompilerT>
void CheckMergeKeepsFormat(const value_store_t expected_type) {
  TempDir dir;
  const std::string input_1 = Compile<CompilerT>(dir, "1.kv", {{"a", "{\"x\":1}"}, {"b", "{\"x\":2}"}});
  const std::string input_2 = Compile<CompilerT>(dir, "2.kv", {{"b", "{\"x\":3}"}, {"c", "[1,2]"}});
  const std::string output = dir.File("merged.kv");

  BOOST_CHECK_EQUAL(0, RunKeyviMerger({"-i", input_1, "-i", input_2, "-o", output}));
  BOOST_CHECK(ValueStoreType(output) == expected_type);

  dictionary::Dictionary d(output);
  BOOST_CHECK_EQUAL("{\"x\":1}", d["a"]->GetValueAsString());
  BOOST_CHECK_EQUAL("{\"x\":3}", d["b"]->GetValueAsString());
  BOOST_CHECK_EQUAL("[1,2]", d["c"]->GetValueAsString());
}

}  // namespace

BOOST_AUTO_TEST_SUITE(KeyviMergerTests)

BOOST_AUTO_TEST_CASE(MergeJson) {
  CheckMergeKeepsFormat<dictionary::JsonDictionaryCompiler>(value_store_t::JSON);
}

BOOST_AUTO_TEST_CASE(MergeJson2) {
  CheckMergeKeepsFormat<dictionary::Json2DictionaryCompiler>(value_store_t::JSON2);
}

BOOST_AUTO_TEST_CASE(MergeMixedFormatsFails) {
  TempDir dir;
  const std::string json = Compile<dictionary::JsonDictionaryCompiler>(dir, "json.kv", {{"a", "1"}});
  const std::string json2 = Compile<dictionary::Json2DictionaryCompiler>(dir, "json2.kv", {{"b", "2"}});

  // migration is only supported for index segments, the error names the format of every input
  const std::vector<std::string> expected_errors = {"same format", json + ": json\n", json2 + ": json2"};
  CheckKeyviMergerFails({"-i", json, "-i", json2, "-o", dir.File("merged.kv")}, expected_errors);
  CheckKeyviMergerFails({"-i", json2, "-i", json, "-o", dir.File("merged.kv")}, expected_errors);
  // also for a directory, e.g. an index with JSON and JSON2 segments
  CheckKeyviMergerFails({"-i", dir.path.string(), "-o", dir.File("merged.out")}, expected_errors);
}

BOOST_AUTO_TEST_CASE(MergeOtherTypesFails) {
  TempDir dir;
  const std::string strings = Compile<dictionary::StringDictionaryCompiler>(dir, "strings.kv", {{"a", "b"}});
  CheckKeyviMergerFails({"-i", strings, "-o", dir.File("merged.kv")}, {strings + ": not a JSON dictionary"});
}

BOOST_AUTO_TEST_SUITE_END()

}  // namespace bin
}  // namespace keyvi
