cmake_minimum_required(VERSION 3.28)
project(uSEEDLinkToMQTTBridge VERSION 0.0.1 LANGUAGES CXX)
enable_testing()
include(FetchContent)

option(BUILD_SHARED_LIBS "Build using shared libraries" OFF)
option(BUILD_TESTS "Compile unit tests" ON) 
option(WITH_CONAN "Build using Conan" OFF)
option(BUILD_CONTAINER "Build containerized application" OFF)
option(USE_CLANG_TIDY "Build using clang-tidy" OFF)
option(STATIC_RUNTIME "Statically link libstdc++ and libgcc into the executable" OFF)
include(CheckCXXCompilerFlag)
include(GenerateExportHeader)

list(APPEND CMAKE_MODULE_PATH ${CMAKE_SOURCE_DIR}/cmake)
set(CMAKE_THREAD_PREFER_PTHREAD TRUE)

# Boost
if(POLICY CMP0167)
  cmake_policy(SET CMP0167 NEW)
endif()
if (NOT BUILD_SHARED_LIBS)
   message("Will attempt to use Boost static libraries")
   set(Boost_USE_STATIC_LIBS ON) 
endif()

if (${WITH_CONAN})
   message("Will use Conan OTLP exporters")
   find_package(opentelemetry-cpp CONFIG COMPONENTS exporter_otlp_grpc exporters_otlp_http REQUIRED)
else()
   find_package(opentelemetry-cpp CONFIG COMPONENTS exporters_otlp_http REQUIRED)
endif()
find_package(spdlog REQUIRED)
find_package(Boost COMPONENTS headers program_options REQUIRED)
find_package(Threads REQUIRED)
find_package(SEEDLink REQUIRED)
find_package(mosquitto REQUIRED)
find_package(RocksDB REQUIRED)
find_package(libmseed REQUIRED)
if (${BUILD_TESTS})
   find_package(Catch2 3 REQUIRED)
endif()

if (${USE_CLANG_TIDY} AND PROJECT_IS_TOP_LEVEL)
   message("Looking for clang-tidy")
   find_program(CLANG_TIDY_EXECUTABLE NAMES "clang-tidy")
   if (CLANG_TIDY_EXECUTABLE)
      message("Using clang-tidy  ${CLANG_TIDY_EXECUTABLE}")
      set(CMAKE_C_CLANG_TIDY   ${CLANG_TIDY_EXECUTABLE} -p ${CMAKE_BINARY_DIR})
      set(CMAKE_CXX_CLANG_TIDY ${CLANG_TIDY_EXECUTABLE} -p ${CMAKE_BINARY_DIR})
      #set(CLANG_TIDY_COMMAND ${CLANG_TIDY_EXECUTABLE} "-config=${CMAKE_SOURCE_DIR}/.clang-tidy")
      set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
   else()
      message("clang-tidy not found")
   endif()
endif()

find_package(Git)
if (Git_FOUND)
   execute_process(
     COMMAND ${GIT_EXECUTABLE} --no-pager log -n 1 HEAD "--pretty=format:%h"
     OUTPUT_VARIABLE uSEEDLinkToMQTTBridge_GITTAG
     RESULT_VARIABLE gitresult
     ERROR_QUIET
     OUTPUT_STRIP_TRAILING_WHITESPACE
   )
   if (gitresult EQUAL 0)
      message(STATUS "Last Git commit: ${uSEEDLinkToMQTTBridge_GITTAG}")
   endif()
else()
   set(uSEEDLinkToMQTTBridge_GITTAG "")
endif()
configure_file(${CMAKE_SOURCE_DIR}/src/version.hpp.in
               ${CMAKE_CURRENT_BINARY_DIR}/include/${PROJECT_NAME}/version.hpp)

set(LIBRARY_HEADER_FILES
    include/${PROJECT_NAME}/bridge.hpp
    include/${PROJECT_NAME}/bridgeOptions.hpp
    include/${PROJECT_NAME}/miniSEEDRecord.hpp
    include/${PROJECT_NAME}/mqttPublisher.hpp
    include/${PROJECT_NAME}/mqttPublisherOptions.hpp
    include/${PROJECT_NAME}/seedLinkClient.hpp
    include/${PROJECT_NAME}/seedLinkClientOptions.hpp
    include/${PROJECT_NAME}/streamSelector.hpp)

set(LIBRARY_SRC
    src/mqttPublisher.cpp
    src/mqttPublisherOptions.cpp
    src/mqttSession.cpp
    src/miniSEEDRecord.cpp
    src/bridge.cpp
    src/bridgeOptions.cpp
    src/seedLinkClient.cpp
    src/seedLinkClientOptions.cpp
    src/streamSelector.cpp
    src/version.cpp)

if (BUILD_SHARED_LIBS)
   add_library(libuSEEDLinkToMQTTBridge SHARED ${LIBRARY_SRC} ${PROTO_SRC})
else()
   add_library(libuSEEDLinkToMQTTBridge STATIC ${LIBRARY_SRC} ${PROTO_SRC})
endif()
add_library(uSEEDLinkToMQTTBridge::libuSEEDLinkToMQTTBridge ALIAS libuSEEDLinkToMQTTBridge)
set_target_properties(libuSEEDLinkToMQTTBridge PROPERTIES
                      OUTPUT_NAME uSEEDLinkToMQTTBridge
                      CXX_STANDARD 23
                      CXX_STANDARD_REQUIRED YES 
                      CXX_EXTENSIONS NO) 
target_include_directories(libuSEEDLinkToMQTTBridge
                           PRIVATE $<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}/include>
                           PRIVATE $<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}>
                           PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}>
                           PUBLIC  $<INSTALL_INTERFACE:>)
target_link_libraries(libuSEEDLinkToMQTTBridge
                      PUBLIC spdlog::spdlog_header_only
                      PRIVATE Boost::headers
                              RocksDB::rocksdb
                              SEEDLink::SEEDLink
                              Threads::Threads
                              mosquitto::libmosquitto
                              mseed::mseed)
target_sources(libuSEEDLinkToMQTTBridge
               PUBLIC FILE_SET HEADERS
                      BASE_DIRS
                         include
                         ${CMAKE_CURRENT_BINARY_DIR}/include
                      FILES
                         ${LIBRARY_HEADER_FILES})


add_executable(uSEEDLinkToMQTTBridge
               src/main.cpp)
set_target_properties(uSEEDLinkToMQTTBridge PROPERTIES
                      CXX_STANDARD 23
                      CXX_STANDARD_REQUIRED YES
                      CXX_EXTENSIONS NO)
target_include_directories(uSEEDLinkToMQTTBridge
                           PRIVATE $<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}/include>
                           PRIVATE $<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}/src>
                           PRIVATE $<BUILD_INTERFACE:${CMAKE_SOURCE_DIR}/lib>
                           PRIVATE $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}>
                          )
target_link_libraries(uSEEDLinkToMQTTBridge
                      PRIVATE uSEEDLinkToMQTTBridge::libuSEEDLinkToMQTTBridge
                              Boost::headers Boost::program_options)
# Ship a single binary: dependencies are static libraries so only glibc
# (which must match the target's) is left as a shared library.
if (${STATIC_RUNTIME})
   message(STATUS "Statically linking libstdc++ and libgcc")
   target_link_options(uSEEDLinkToMQTTBridge PRIVATE -static-libstdc++ -static-libgcc)
endif()
if (${WITH_CONAN})
   target_link_libraries(uSEEDLinkToMQTTBridge
                         PRIVATE opentelemetry-cpp::opentelemetry-cpp
                                 opentelemetry-cpp::proto_grpc
                                 opentelemetry-cpp::exporter_otlp_grpc
                                 opentelemetry-cpp::exporter_otlp_grpc_client
                                 opentelemetry-cpp::exporter_otlp_grpc_metrics
                                 opentelemetry-cpp::exporter_otlp_http
                                 opentelemetry-cpp::exporter_otlp_http_client
                                 opentelemetry-cpp::exporter_otlp_http_metric
                                 opentelemetry-cpp::exporter_otlp_http_log
                                 opentelemetry-cpp::metrics
                                 opentelemetry-cpp::common
                                 opentelemetry-cpp::api)
   target_compile_definitions(uSEEDLinkToMQTTBridge PRIVATE WITH_OTLP_GRPC)
else()
   target_link_libraries(uSEEDLinkToMQTTBridge
                         PRIVATE opentelemetry-cpp::otlp_http_log_record_exporter
                                 opentelemetry-cpp::otlp_http_metric_exporter)
endif()

##########################################################################################
#                                         Tests                                          #
##########################################################################################

if (PROJECT_IS_TOP_LEVEL AND ${BUILD_TESTS})
   message("Will build unit tests")
   add_executable(unitTests
                  testing/boundedQueue.cpp
                  testing/bridge.cpp
                  testing/miniSEEDRecord.cpp
                  testing/seedLink.cpp
                  testing/mqttPublisher.cpp
                  testing/seedLinkClient.cpp)
   set_target_properties(unitTests PROPERTIES
                         CXX_STANDARD 23
                         CXX_STANDARD_REQUIRED YES
                         CXX_EXTENSIONS NO)
   target_link_libraries(unitTests
                         PRIVATE
                            uSEEDLinkToMQTTBridge::libuSEEDLinkToMQTTBridge
                            mseed::mseed
                            mosquitto::libmosquitto
                            spdlog::spdlog_header_only
                            Threads::Threads
                            Catch2::Catch2WithMain)
   # The MQTT client tests run against a real broker when one is available
   find_program(MOSQUITTO_BROKER_EXECUTABLE mosquitto
                PATHS /usr/local/sbin /usr/sbin)
   find_program(OPENSSL_EXECUTABLE openssl)
   if (MOSQUITTO_BROKER_EXECUTABLE)
      target_compile_definitions(unitTests PRIVATE
                                 MOSQUITTO_BROKER="${MOSQUITTO_BROKER_EXECUTABLE}")
   endif()
   if (OPENSSL_EXECUTABLE)
      target_compile_definitions(unitTests PRIVATE
                                 OPENSSL_EXECUTABLE="${OPENSSL_EXECUTABLE}")
   endif()
   add_test(NAME unitTests
            COMMAND $<TARGET_FILE:unitTests>)
endif()

##########################################################################################
#                                      Installation                                      #
##########################################################################################
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
configure_package_config_file(
    cmake/${PROJECT_NAME}Config.cmake.in "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}Config.cmake"
    INSTALL_DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/${PROJECT_NAME}")
write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}ConfigVersion.cmake"
    VERSION "${version}"
    COMPATIBILITY AnyNewerVersion
)

install(TARGETS libuSEEDLinkToMQTTBridge
        EXPORT ${PROJECT_NAME}Targets
        FILE_SET HEADERS
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
        ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
        COMPONENT libraries)
install(TARGETS uSEEDLinkToMQTTBridge
        RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
        COMPONENT applications)
install(EXPORT ${PROJECT_NAME}Targets
        NAMESPACE ${PROJECT_NAME}::
        FILE ${PROJECT_NAME}Targets.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/${PROJECT_NAME})
install(FILES
        ${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}Config.cmake
        ${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}ConfigVersion.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/${PROJECT_NAME})

##########################################################################################
#                                     CPack Packaging                                    #
##########################################################################################
# The tarball is what the container is built from: Dockerfile.u26 expects
# ${PROJECT_NAME}-${PROJECT_VERSION}-Linux.tar.gz, which is CPack's default
# name for a TGZ on Linux.
set(CPACK_PACKAGE_NAME ${PROJECT_NAME})
set(CPACK_PACKAGE_VENDOR "UUSS")
set(CPACK_PACKAGE_CONTACT "ben.baker@utah.edu")
set(CPACK_PACKAGE_LICENSE "MIT")
set(CPACK_PACKAGE_DESCRIPTION_SUMMARY "Bridges protocols.  Data is read from a SEEDLink client and exported via MQTT.")
set(CPACK_PACKAGE_INSTALL_DIRECTORY ${CPACK_PACKAGE_NAME})
set(CPACK_VERBATIM_VARIABLES YES)
set(CPACK_PACKAGE_VERSION ${PROJECT_VERSION})
set(CPACK_PACKAGE_VERSION_MAJOR ${PROJECT_VERSION_MAJOR})
set(CPACK_PACKAGE_VERSION_MINOR ${PROJECT_VERSION_MINOR})
set(CPACK_PACKAGE_VERSION_PATCH ${PROJECT_VERSION_PATCH})
set(CPACK_RESOURCE_FILE_LICENSE "${CMAKE_SOURCE_DIR}/LICENSE")
set(CPACK_PACKAGE_DESCRIPTION_FILE "${CMAKE_SOURCE_DIR}/README.md")
set(CPACK_RESOURCE_FILE_README "${CMAKE_SOURCE_DIR}/README.md")
set(CPACK_RESOURCE_FILE_WELCOME "${CMAKE_SOURCE_DIR}/README.md")
set(CPACK_GENERATOR TGZ)
include(CPack)

##########################################################################################
#                                        Containers                                      #
##########################################################################################
#if (${BUILD_CONTAINER})
#   configure_file(${CMAKE_CURRENT_SOURCE_DIR}/scripts/Dockerfile.u26.in
#                  ${CMAKE_CURRENT_BINARY_DIR}/Dockerfile.u26 @ONLY)
#   find_program(buildah_EXECUTABLE buildah)
#   if (buildah_EXECUTABLE)
#      # Local convenience: cmake --build . --target buildah
#      add_custom_target(buildah
#                        COMMENT "Preparing the container with buildah"
#                        COMMAND ${CMAKE_CPACK_COMMAND} -G TGZ
#                        COMMAND ${buildah_EXECUTABLE} bud -t uearthscopedataselectambassador:${PROJECT_VERSION} -t uearthscopedataselectambassador:latest -f ./Dockerfile.u26
#                        WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR} VERBATIM)
#      add_dependencies(buildah uEarthscopeDataselectHTTPAmbassador uEarthscopeDataselectGRPCAmbassador)
#   endif()
#endif()

