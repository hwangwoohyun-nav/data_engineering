#!/usr/bin/env bash
# Hive Metastore 가 S3 위치를 확인하려면 hadoop-aws(이미지에 있음) + AWS SDK v2 번들(이미지에 없음)이 필요하다.
# Hadoop 3.4.1(apache/hive:standalone-metastore-4.2.1) 이 쓰는 번들 버전을 받는다. jar 는 gitignore.
set -euo pipefail
cd "$(dirname "$0")"
VERSION=2.24.6
[ -f "bundle-$VERSION.jar" ] || curl -fL -o "bundle-$VERSION.jar.part" "https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/$VERSION/bundle-$VERSION.jar" && mv -f "bundle-$VERSION.jar.part" "bundle-$VERSION.jar" 2>/dev/null || true
ls -la "bundle-$VERSION.jar"
