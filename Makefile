BIN_NAME ?= rclone
PREFIX ?= $(HOME)/.local
BINDIR ?= $(PREFIX)/bin
BUILD_DIR ?= build
BIN := $(BUILD_DIR)/$(BIN_NAME)

.PHONY: all deps upgrade tidy test build install clean

all: build

deps:
	go mod download
	go mod tidy

upgrade:
	go get -u ./...
	go mod tidy

tidy:
	go mod tidy

test:
	go test ./...

build:
	mkdir -p $(BUILD_DIR)
	go build -o $(BIN) .

install: build
	mkdir -p $(BINDIR)
	install -m 0755 $(BIN) $(BINDIR)/$(BIN_NAME)

clean:
	rm -rf $(BUILD_DIR)
