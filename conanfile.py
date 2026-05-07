from conan import ConanFile
from conan.tools.cmake import CMakeToolchain, CMakeDeps, CMake, cmake_layout
from conan.tools.files import copy


class BeamsIpcConan(ConanFile):
    name = "beams_ipc"
    version = "0.1.0"
    license = "MIT"
    description = "C++ IPC library with a DDS backend (Fast-DDS), public API hides the backend"
    settings = "os", "arch", "compiler", "build_type"
    options = {
        "shared": [True, False],
        "fPIC": [True, False],
        "build_tests": [True, False],
        "build_examples": [True, False],
    }
    default_options = {
        "shared": False,
        "fPIC": True,
        "build_tests": True,
        "build_examples": True,
    }

    exports_sources = (
        "CMakeLists.txt",
        "cmake/*",
        "include/*",
        "src/*",
        "tests/*",
        "examples/*",
    )

    def configure(self):
        if self.options.shared:
            self.options.rm_safe("fPIC")

    def requirements(self):
        self.requires("fast-dds/3.4.0")
        self.requires("fast-cdr/2.3.0")

    def build_requirements(self):
        if self.options.build_tests:
            self.test_requires("gtest/1.14.0")

    def layout(self):
        cmake_layout(self)

    def generate(self):
        deps = CMakeDeps(self)
        deps.generate()
        tc = CMakeToolchain(self)
        tc.variables["BEAMS_IPC_BUILD_TESTS"] = bool(self.options.build_tests)
        tc.variables["BEAMS_IPC_BUILD_EXAMPLES"] = bool(self.options.build_examples)
        tc.generate()

    def build(self):
        cmake = CMake(self)
        cmake.configure()
        cmake.build()

    def package(self):
        cmake = CMake(self)
        cmake.install()

    def package_info(self):
        self.cpp_info.libs = ["beams_ipc"]
        self.cpp_info.set_property("cmake_file_name", "beams_ipc")
        self.cpp_info.set_property("cmake_target_name", "beams_ipc::beams_ipc")
