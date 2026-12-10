CXX ?= g++
CXXFLAGS := -std=c++17 -O2 -pthread -Wall -Wextra
BIN := build
SRC := src

ALL := $(BIN)/service $(BIN)/terminal $(BIN)/editor \
       $(BIN)/watchdog $(BIN)/tool $(BIN)/verify $(BIN)/lineproxy

all: $(ALL)

$(BIN):
	mkdir -p $(BIN)

$(BIN)/%: $(SRC)/%.cpp $(SRC)/common.h | $(BIN)
	$(CXX) $(CXXFLAGS) $< -o $@

$(BIN)/lineproxy: $(SRC)/proxy.cpp $(SRC)/common.h | $(BIN)
	$(CXX) $(CXXFLAGS) $< -o $@

clean:
	rm -rf $(BIN)

.PHONY: all clean
