from conan import ConanFile
from conan.tools.build import can_run
from conan.tools.cmake import cmake_layout, CMake, CMakeDeps, CMakeToolchain

class uSEEDLinkToMQTTBridgeConan(ConanFile):
   name = "uSEEDLinkToMQTTBridge"
   #version = "0.0.1"
   license = "MIT"
   description = "A bridge that maps seismic (miniSEED) data packets in SEEDLink to an MQTT broker."
   url = "https://github.com/uofuseismo/uSEEDLinkToMQTTBridge"
   #topics = ("cache", "in-memory")
   settings = "os", "compiler", "build_type", "arch"
   options = {"build_tests" : [True, False],
              "build_training" : [True, False],
              "with_conan" : [True, False]}
   default_options = {"opentelemetry-cpp/*:with_otlp_http": "True",
                      "opentelemetry-cpp/*:with_otlp_grpc": "True",
                      "opentelemetry-cpp/*:with_abi_v2" : "True",
                      "spdlog/*:header_only" : "True",
                      "build_tests" : "True",
                      "build_training" : "False",
                      "with_conan" : "True",}
   # Of Boost's compiled libraries only program_options (which needs
   # container) is used; the rest (property_tree, algorithm) is header only.  Skipping the others saves
   # build time and avoids packaging failures like Boost.Cobalt's with gcc 14
   # on trixie.  Options a recipe revision lacks (e.g., cobalt_io) are ignored.
   default_options.update({f"boost/*:without_{library}": "True" for library in (
       "atomic", "charconv", "chrono", "cobalt", "cobalt_io", "cobalt_io_ssl",
       "context", "contract", "coroutine", "date_time",
       "exception", "fiber", "filesystem", "graph", "iostreams", "json",
       "locale", "log", "math", "nowide", "process", "random", "regex",
       "serialization", "stacktrace", "system", "test", "thread", "timer",
       "type_erasure", "url", "wave")})
   export_sources = "CMakeLists.txt", "LICENSE", "README.md", "cmake/*", "src/*", "testing/*"
   generators = "CMakeDeps", "CMakeToolchain"

   def requirements(self):
       # dependencies
       self.requires("opentelemetry-cpp/1.26.0")
       self.requires("boost/1.91.0")
       self.requires("spdlog/1.17.0")
       self.requires("mosquitto/2.0.22")
       self.requires("rocksdb/11.1.1")

   def build_requirements(self):
       # test dependncies and build tools
       self.test_requires("catch2/3.16.1")

   def layout(self):
       # defines the project layout
       cmake_layout(self)
 
   def build(self):
       # invokes the build system
       cmake = CMake(self)
       cmake.configure()
       cmake.build()
       #if can_run(self):
       #   # run tests particularly CTest 
       #   cmake.test()

   def test(self):
       if can_run(self):
          cmake.test()

   #def generate(self):
   #    tc = CMakeToolchain(self)
   #    tc.generate()

   def package(self):
       # copies files from the build to package folder
       cmake = CMake(self)
       cmake.install()

   def package_info(self):
       self.cpp_info.libs = ["uSEEDLinkToMQTTBridge"]

