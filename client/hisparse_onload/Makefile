# Developer build without CMake: `make test` compiles the library and runs the unit tests.
CXX ?= g++
CXXFLAGS ?= -std=c++17 -O2 -g -Wall -Wextra -Werror -fPIC -pthread -DHISPARSE_ONLOAD_USE_GTEST=0
INCLUDES := -Iinclude -Itests -I.
BUILD := build
LIB := $(BUILD)/libhisparse_onload.so
TESTS := $(BUILD)/onload_tests
SOURCES := $(wildcard src/*.cc)
OBJECTS := $(SOURCES:src/%.cc=$(BUILD)/%.o)
TEST_SOURCES := $(wildcard tests/*_test.cc) tests/main.cc
TEST_OBJECTS := $(TEST_SOURCES:%.cc=$(BUILD)/%.o)
BENCH_SOURCES := $(wildcard bench/*.cc)
BENCHES := $(BENCH_SOURCES:%.cc=$(BUILD)/%)

.PHONY: all test bench clean
all: $(LIB)

$(BUILD)/%.o: src/%.cc | $(BUILD)
	$(CXX) $(CXXFLAGS) $(INCLUDES) -MMD -MP -c $< -o $@

$(BUILD)/tests/%.o: tests/%.cc | $(BUILD)
	mkdir -p $(BUILD)/tests
	$(CXX) $(CXXFLAGS) $(INCLUDES) -MMD -MP -c $< -o $@

$(LIB): $(OBJECTS)
	$(CXX) -shared -o $@ $^ -lpthread

$(TESTS): $(TEST_OBJECTS) $(OBJECTS)
	$(CXX) -o $@ $^ -lpthread

$(BUILD)/bench/%: bench/%.cc | $(BUILD)
	mkdir -p $(BUILD)/bench
	$(CXX) $(CXXFLAGS) $(INCLUDES) $< $(OBJECTS) -lpthread -o $@

test: $(LIB) $(TESTS)
	$(TESTS)

bench: $(BENCHES)

$(BUILD):
	mkdir -p $(BUILD)

clean:
	rm -rf $(BUILD)

-include $(OBJECTS:.o=.d) $(TEST_OBJECTS:.o=.d)
