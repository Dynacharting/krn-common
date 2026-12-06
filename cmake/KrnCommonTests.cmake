# krn_common_tests: krn's krn_market_tests, imported verbatim from krn at
# ca544ec (purity SPEC D13, D17). Path mapping: identity. The list mirrors
# krn's KRN_MARKET_TEST_SOURCES there, plus MarketConfigTest.cpp and
# MarketRegistrationTest.cpp (ENC-1576), MarketFillDeclarationTest.cpp
# (ENC-1769) and MarketAsOfTest.cpp (ENC-1886).
# Included from the root CMakeLists.txt when KRN_COMMON_BUILD_TESTS is ON,
# after KrnEngine.cmake, KrnConnectorMarket.cmake and googletest.
#
# Not imported (D13): the corpus, tests/support/CorpusPath.hpp and
# tests/support/ClockCoherentHarness.hpp. They are read from the fetched
# engine tree: the imported files include "../support/<name>.hpp", which
# resolves through ${krn_SOURCE_DIR}/tests/core (any directory beside the
# engine's tests/support/; krn's tests/market/ is gone since ENC-1570), and
# CorpusPath.hpp finds the corpus through KRN_TEST_SOURCE_DIR=${krn_SOURCE_DIR}.

set(KRN_COMMON_TEST_SOURCES
  tests/book/BookRebuildParityTest.cpp
  tests/book/CrossedBookTest.cpp
  tests/book/OrderBookTest.cpp
  tests/feed/FeedEventDispatchTest.cpp
  tests/feed/IngressApplierTest.cpp
  tests/feed/ItchAtomicsTest.cpp
  tests/feed/ItchAdapterTest.cpp
  tests/feed/ItchSemanticTest.cpp
  tests/feed/RecordAdapterTest.cpp
  tests/flow/FlowAbsorptionTest.cpp
  tests/flow/FlowConfigTest.cpp
  tests/flow/FlowFleetingTest.cpp
  tests/flow/FlowLargeOrderTest.cpp
  tests/flow/FlowOperatorTest.cpp
  tests/flow/FlowPushedKeysTest.cpp
  tests/flow/FlowReplaceTest.cpp
  tests/flow/FlowModifyTest.cpp
  tests/flow/FlowSweepTest.cpp
  tests/flow/FlowTestRig.hpp
  tests/flow/FlowVocabularyTest.cpp
  tests/ob/ObAsOfTest.cpp
  tests/ob/ObCaptureModeTest.cpp
  tests/ob/ObKeyTest.cpp
  tests/ob/ObLastChangeTest.cpp
  tests/ob/ObMaterializerTest.cpp
  tests/ob/ObProviderTest.cpp
  tests/market/AtomicFunctionsTest.cpp
  tests/market/AtomicKeyNamespaceMarketTest.cpp
  tests/market/BookDepthTest.cpp
  tests/market/BootstrapIdempotenceTest.cpp
  tests/market/ClockCoherentCorpusSweepTest.cpp
  tests/market/ConnectorLifecycleRealTest.cpp
  tests/market/GapFixesTest.cpp
  tests/market/IndicatorsTest.cpp
  tests/market/IntegrationTest.cpp
  tests/market/LegacyTASuite.hpp
  tests/market/MarketAsOfTest.cpp
  tests/market/MarketTAReadSelectionTest.cpp
  tests/market/MarketTAHotPathTest.cpp
  tests/market/MarketOutputWarmupTest.cpp
  tests/market/MarketConfigTest.cpp
  tests/market/MarketFieldMapTest.cpp
  tests/market/MarketFillDeclarationTest.cpp
  tests/market/MarketRegistrationTest.cpp
  tests/market/MarketTANumericTest.cpp
  tests/market/WsFeedClientReconnectTest.cpp
  tests/market/test_bootstrap.cpp
)
list(TRANSFORM KRN_COMMON_TEST_SOURCES PREPEND "${PROJECT_SOURCE_DIR}/")

# The feed-port script tests, imported verbatim from krn at
# ca544ec (D6); path mapping: identity. They drive krn_server.
set(KRN_COMMON_TEST_SCRIPTS
  tests/scripts/check_market_no_wall_clock.py
  tests/scripts/feed_port_override_test.py
  tests/scripts/feed_url_env_test.py
  tests/scripts/port_conflict_test.py
)
list(TRANSFORM KRN_COMMON_TEST_SCRIPTS PREPEND "${PROJECT_SOURCE_DIR}/")

# Data files the tests read from the source tree (ENC-1817: the captured ITCH
# fixture behind ItchAtomicsTest, and its provenance).
set(KRN_COMMON_TEST_DATA
  tests/feed/itch_live_capture.README
  tests/feed/itch_live_capture.ndjson
)
list(TRANSFORM KRN_COMMON_TEST_DATA PREPEND "${PROJECT_SOURCE_DIR}/")

# Every file under tests/ is listed, so an imported file the build skips is a
# configure error, not a silent gap.
file(GLOB_RECURSE _kct_on_disk LIST_DIRECTORIES false "${PROJECT_SOURCE_DIR}/tests/*")
set(_kct_listed ${KRN_COMMON_TEST_SOURCES} ${KRN_COMMON_TEST_SCRIPTS} ${KRN_COMMON_TEST_DATA})
list(SORT _kct_on_disk)
list(SORT _kct_listed)
if (NOT _kct_on_disk STREQUAL _kct_listed)
  message(FATAL_ERROR
    "krn-common: tests/ on disk [${_kct_on_disk}] differs from "
    "krn_common_tests' list [${_kct_listed}]")
endif()

# The three engine-tree files, resolved from the fetched engine only.
file(REAL_PATH "${krn_SOURCE_DIR}" _kct_krn)
set(_kct_include_root "${_kct_krn}/tests/core")
foreach (_kct_f IN ITEMS
    tests/support/CorpusPath.hpp
    tests/support/ClockCoherentHarness.hpp
    tests/treebuilder/corpus_requests.json)
  if (EXISTS "${PROJECT_SOURCE_DIR}/${_kct_f}")
    message(FATAL_ERROR "krn-common: ${_kct_f} must not exist here; it is read "
      "from the engine tree (SPEC D13)")
  endif()
  if (NOT EXISTS "${_kct_krn}/${_kct_f}")
    message(FATAL_ERROR "krn-common: ${_kct_krn}/${_kct_f} not found in the engine tree")
  endif()
  message(STATUS "krn-common: krn_common_tests reads ${_kct_krn}/${_kct_f}")
endforeach()
# "../support/<name>.hpp" through the include root must land on those files.
foreach (_kct_h IN ITEMS CorpusPath.hpp ClockCoherentHarness.hpp)
  set(_kct_via "${_kct_include_root}/../support/${_kct_h}")
  if (NOT IS_DIRECTORY "${_kct_include_root}" OR NOT EXISTS "${_kct_via}")
    message(FATAL_ERROR "krn-common: ${_kct_via} does not resolve; the include "
      "root ${_kct_include_root} must be a directory beside the engine's tests/support/")
  endif()
  file(REAL_PATH "${_kct_via}" _kct_via_real)
  if (NOT _kct_via_real STREQUAL "${_kct_krn}/tests/support/${_kct_h}")
    message(FATAL_ERROR "krn-common: ../support/${_kct_h} resolves to ${_kct_via_real}, "
      "not ${_kct_krn}/tests/support/${_kct_h}")
  endif()
  message(STATUS "krn-common: ../support/${_kct_h} -> ${_kct_via_real} (include root ${_kct_include_root})")
endforeach()

add_executable(krn_common_tests ${KRN_COMMON_TEST_SOURCES})
target_include_directories(krn_common_tests PRIVATE "${_kct_include_root}")
target_compile_definitions(krn_common_tests PRIVATE
  KRN_TEST_SOURCE_DIR="${_kct_krn}"
  KRN_COMMON_SOURCE_DIR="${PROJECT_SOURCE_DIR}")
target_link_libraries(krn_common_tests PRIVATE
  krn_connector_market krn::krn_engine krn_plugin_reference GTest::gtest_main)
list(LENGTH KRN_COMMON_TEST_SOURCES _kct_n)
message(STATUS "krn-common: krn_common_tests: ${_kct_n} files, all listed")
add_test(NAME krn_common_tests
  COMMAND krn_common_tests
  WORKING_DIRECTORY "$<TARGET_FILE_DIR:krn_common_tests>")

# krn_port_conflict is the feedPort half only (port_conflict_test.py's `feed`
# case); its wsPort half stays in krn as krn_port_conflict_ws (ENC-1561).
# Python3 is required: a missing interpreter must not drop these silently.
find_package(Python3 COMPONENTS Interpreter REQUIRED)
add_test(NAME krn_port_conflict
  COMMAND "${Python3_EXECUTABLE}"
          "${PROJECT_SOURCE_DIR}/tests/scripts/port_conflict_test.py"
          "$<TARGET_FILE:krn_server>" feed)
set_tests_properties(krn_port_conflict PROPERTIES TIMEOUT 120)
add_test(NAME krn_feed_port_override
  COMMAND "${Python3_EXECUTABLE}"
          "${PROJECT_SOURCE_DIR}/tests/scripts/feed_port_override_test.py"
          "$<TARGET_FILE:krn_server>")
set_tests_properties(krn_feed_port_override PROPERTIES TIMEOUT 120)
# ENC-1940: KRN_FEED_URL / KRN_FEED_SYMBOLS reach a market.wsclient ingress,
# lose to explicit config ingress, and a run with no feed source says so.
add_test(NAME krn_feed_url_env
  COMMAND "${Python3_EXECUTABLE}"
          "${PROJECT_SOURCE_DIR}/tests/scripts/feed_url_env_test.py"
          "$<TARGET_FILE:krn_server>")
set_tests_properties(krn_feed_url_env PROPERTIES TIMEOUT 120)

# ENC-1767 (chart fill SPEC D-f): connectors/market/src reads no wall clock,
# but for the per-site allowlist inside the script (the feed server's idle
# timeout; the ITCH session anchor, deferred to ENC-1817). The selftest proves
# the matcher and the allowlist logic trip on what they must.
add_test(NAME krn_market_no_wall_clock
  COMMAND "${Python3_EXECUTABLE}"
          "${PROJECT_SOURCE_DIR}/tests/scripts/check_market_no_wall_clock.py"
          "${PROJECT_SOURCE_DIR}")
add_test(NAME krn_market_no_wall_clock_selftest
  COMMAND "${Python3_EXECUTABLE}"
          "${PROJECT_SOURCE_DIR}/tests/scripts/check_market_no_wall_clock.py" --selftest)
