#!/usr/bin/env bash
# Hive Metastore(apache/hive:standalone-metastore-4.2.1) 가 S3(s3a) 경로를 만들려면 hadoop-aws 가 쓰는 AWS SDK v2 번들 jar 가 필요한데
# 이미지에 없다. Maven Central 에서 받아 .presto/jars/ (gitignore) 에 두고 docker-compose.yml 이 컨테이너에 마운트한다. 약 560MB, 한 번만.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .presto/jars
JAR=.presto/jars/bundle-2.24.6.jar
if [ ! -s "$JAR" ]; then
  echo "downloading $JAR ..."
  curl -fL --progress-bar -o "$JAR.part" https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.24.6/bundle-2.24.6.jar
  mv "$JAR.part" "$JAR"
fi
ls -la "$JAR"
