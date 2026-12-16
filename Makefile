# ==============================================================================
# KairoBot — Unified Open-Source Build, Multi-Platform APK & QA Makefile
# Pure Go 1.24 Standard Library Backend + 8-Language Web Console + Android Host
# ==============================================================================

SHELL := /bin/bash
APP_NAME := musegrokd
LISTEN_ADDR ?= 127.0.0.1:18765
DATA_ROOT ?= ./.kairobot-data
DIST_DIR := dist
APK_OUT := $(DIST_DIR)/KairoBot_v8.0_release.apk
ANDROID_JNI_SO := android-app/app/src/main/jniLibs/arm64-v8a/libmusegrokd.so

.PHONY: help run build build-android-so apk install test vet qa-suite init-keystore clean

help:
	@echo "======================================================================"
	@echo " KairoBot — Developer & Build Commands"
	@echo "======================================================================"
	@echo "  make run               Start KairoBot daemon & 8-language Web Console locally"
	@echo "  make build             Compile host static binary ($(DIST_DIR)/$(APP_NAME))"
	@echo "  make test              Run go vet + Go race detector tests across all 18 packages"
	@echo "  make qa-suite          Run 37-gate acceptance, multilingual & security red-team suite"
	@echo "  make build-android-so  Cross-compile Android arm64 embedded engine (libmusegrokd.so)"
	@echo "  make init-keystore     Generate custom Android release signing keystore"
	@echo "  make apk               Cross-compile Go engine & build signed Android APK"
	@echo "  make install           Build & install KairoBot APK onto connected Android device"
	@echo "  make clean             Clean build outputs and local dev directories"
	@echo "======================================================================"

run:
	@echo "🚀 Starting KairoBot on http://$(LISTEN_ADDR) (data: $(DATA_ROOT))"
	go run ./cmd/musegrokd --listen "$(LISTEN_ADDR)" --root "$(DATA_ROOT)"

build:
	@mkdir -p $(DIST_DIR)
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o $(DIST_DIR)/$(APP_NAME) ./cmd/musegrokd
	@echo "✓ Built $(DIST_DIR)/$(APP_NAME)"

vet:
	gofmt -s -w cmd internal
	go vet ./...

test: vet
	go test -race -count=1 ./...
	@echo "✓ All Go packages passed race & unit tests"

qa-suite:
	python3 scripts/v7_acceptance_suite.py

build-android-so:
	@mkdir -p $(dir $(ANDROID_JNI_SO))
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -ldflags="-s -w" -o $(ANDROID_JNI_SO) ./cmd/musegrokd
	@echo "✓ Cross-compiled arm64 engine -> $(ANDROID_JNI_SO)"

init-keystore:
	chmod +x scripts/gen_keystore.sh
	./scripts/gen_keystore.sh

apk: build-android-so
	@mkdir -p $(DIST_DIR)
	cd android-app && ./gradlew assembleRelease --no-daemon
	cp android-app/app/build/outputs/apk/release/app-release.apk $(APK_OUT)
	@echo "✓ APK ready: $(APK_OUT)"

install: apk
	@DEV="$${DEV:-$$(adb devices | awk 'NR>1 && $$2=="device" {print $$1; exit}')}"; \
	if [ -z "$$DEV" ]; then echo "❌ No connected Android device found (adb devices)" >&2; exit 1; fi; \
	echo "📲 Installing KairoBot to $$DEV ..."; \
	adb -s "$$DEV" install -r $(APK_OUT); \
	adb -s "$$DEV" shell am start -n com.musegrok.localnode/.MainActivity

clean:
	rm -rf $(DIST_DIR) .kairobot-data .xiaoling-data android-app/build android-app/app/build android-app/.gradle scripts/__pycache__
	@echo "✓ Cleaned build artifacts"
