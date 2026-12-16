#!/usr/bin/env bash
# Generate a local Android V3 release signing keystore for KairoBot custom / white-label builds.
set -euo pipefail

cd "$(dirname "$0")/.."
KS_DIR="android-app/keystore"
KS_FILE="${KAIROBOT_KEYSTORE_FILE:-$KS_DIR/release.jks}"
KS_ALIAS="${KAIROBOT_KEY_ALIAS:-kairobot}"
KS_PASS="${KAIROBOT_KEYSTORE_PASS:-changeit_kairobot_2026}"

mkdir -p "$KS_DIR"
if [ -f "$KS_FILE" ]; then
  echo "[gen_keystore] Keystore already exists at $KS_FILE"
  exit 0
fi

keytool -genkeypair \
  -v \
  -keystore "$KS_FILE" \
  -alias "$KS_ALIAS" \
  -keyalg RSA \
  -keysize 2048 \
  -validity 10000 \
  -storepass "$KS_PASS" \
  -keypass "$KS_PASS" \
  -dname "CN=KairoBot OpenSource Dev, OU=AgentOS, O=Community, L=San Francisco, ST=CA, C=US"

echo "[gen_keystore] Created $KS_FILE (alias=$KS_ALIAS)."
echo "Build with custom release signature:"
echo "  KAIROBOT_KEYSTORE_PASS='$KS_PASS' KAIROBOT_KEY_ALIAS='$KS_ALIAS' make apk"
