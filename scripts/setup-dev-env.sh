#!/bin/sh
# Reproduces the development environment on Ubuntu 24.04 using only distro packages
# plus GitHub (for the gRPC protoc plugin source). Needs root. Safe to re-run.
set -e
rm -f /etc/apt/sources.list.d/nodesource.list* 2>/dev/null || true
apt-get update -qq >/dev/null 2>&1 || true
apt-get install -y -qq openjdk-21-jdk-headless junit5 libpostgresql-jdbc-java libprotobuf-java protobuf-compiler \
  libgrpc-java libjackson2-databind-java libprotoc-dev libprotobuf-dev libgeronimo-annotation-1.3-spec-java g++ postgresql libnetty-tcnative-java libnetty-tcnative-jni >/tmp/apt.log 2>&1

# TLS needs ALPN, which this distro's netty only gets through OpenSSL (netty-tcnative). The package names
# the library with a hyphen but netty looks for an underscore, and it rejects a symlink. So copy it.
for so in /usr/lib/*-linux-gnu/jni/libnetty-tcnative.so; do
  cp "$so" "$(dirname "$so")/libnetty_tcnative.so"
done

# protoc-gen-grpc-java is not packaged: build it from the matching grpc-java tag.
# (protobuf 3.21 renamed java_names.h to names.h; a one-line shim bridges the old include.)
if [ ! -x /usr/local/bin/protoc-gen-grpc-java ]; then
  mkdir -p /tmp/plug/inc/google/protobuf/compiler/java && cd /tmp/plug
  curl -sL -m 120 -o grpc-java.tgz https://codeload.github.com/grpc/grpc-java/tar.gz/refs/tags/v1.41.3
  tar -xzf grpc-java.tgz
  echo '#include <google/protobuf/compiler/java/names.h>' > inc/google/protobuf/compiler/java/java_names.h
  cd grpc-java-1.41.3/compiler/src/java_plugin/cpp
  g++ -std=c++14 -O1 -I/tmp/plug/inc -o /usr/local/bin/protoc-gen-grpc-java java_plugin.cpp java_generator.cpp -lprotoc -lprotobuf -lpthread
fi

# PostgreSQL for the storage tests (commit timestamps enable the strongest fencing check).
pg_ctlcluster 16 main start 2>/dev/null || true
sleep 3
su postgres -c "psql -tc \"select 1 from pg_roles where rolname='lazarus'\"" | grep -q 1 || \
  su postgres -c "psql -c \"CREATE ROLE lazarus LOGIN PASSWORD 'lazarus' SUPERUSER\"" >/dev/null
su postgres -c "psql -tc \"select 1 from pg_database where datname='lazarus'\"" | grep -q 1 || \
  su postgres -c "psql -c \"CREATE DATABASE lazarus OWNER lazarus\"" >/dev/null
if [ "$(su postgres -c "psql -tAc 'show track_commit_timestamp'")" != "on" ]; then
  su postgres -c "psql -c \"ALTER SYSTEM SET track_commit_timestamp = on\"" >/dev/null
  pg_ctlcluster 16 main restart; sleep 3
fi
echo "environment ready. export LAZARUS_PG_URL='jdbc:postgresql://127.0.0.1:5432/lazarus?user=lazarus&password=lazarus'"
