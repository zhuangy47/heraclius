#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
LIB_DIR="$SCRIPT_DIR/library"

JDK11_HOME="${JDK11_HOME:-/usr/lib/jvm/java-11-openjdk-amd64}"
if [[ ! -x "$JDK11_HOME/bin/javac" ]]; then
  sudo apt-get update -y
  sudo apt-get install -y openjdk-11-jdk
fi
if [[ ! -x "$JDK11_HOME/bin/javac" ]]; then
  echo "JDK 11 not at $JDK11_HOME after install — set JDK11_HOME explicitly" >&2
  exit 1
fi
export JAVA_HOME="$JDK11_HOME"
export PATH="$JAVA_HOME/bin:$PATH"
echo "Using JAVA_HOME=$JAVA_HOME"

if [[ ! -d "$LIB_DIR" ]]; then
  git clone --depth=1 https://github.com/bft-smart/library.git "$LIB_DIR"
fi

DEMO_PKG="$LIB_DIR/src/main/java/bftsmart/demo/map"
mkdir -p "$DEMO_PKG"
cp "$SCRIPT_DIR/BenchClient.java" "$DEMO_PKG/BenchClient.java"

cd "$LIB_DIR"
chmod +x ./gradlew
./gradlew --no-daemon installDist

DIST="$LIB_DIR/build/install/library"
if [[ ! -d "$DIST/lib" || ! -x "$DIST/smartrun.sh" ]]; then
  echo "installDist did not produce expected layout under $DIST" >&2
  exit 1
fi

echo "Run cd $DIST && ./smartrun.sh bftsmart.demo.map.MapServer <id>"
