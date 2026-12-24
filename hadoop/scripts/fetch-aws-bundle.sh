#!/usr/bin/env bash
# S3A(hadoop-aws, 이미지의 common/lib 에 있음) 가 쓰는 AWS SDK v2 번들 jar 는 이미지에 없다 (14장).
# hadoop-project 3.5.0 pom 의 aws-java-sdk-v2.version 과 같은 2.35.4 를 Maven Central 에서 jars/ (gitignore) 에 받고,
# docker-compose.yml 이 /opt/hadoop/jars 로 마운트하며 hadoop.env 의 HADOOP_CLASSPATH / yarn.application.classpath 가 그 디렉터리를 본다. 약 600MB, 한 번만.
set -euo pipefail
cd "$(dirname "$0")/.."
VER=2.35.4
JAR=jars/bundle-$VER.jar
if [ ! -s "$JAR" ]; then
  echo "downloading $JAR ..."
  curl -fL --progress-bar -o "$JAR.part" "https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/$VER/bundle-$VER.jar"
  mv "$JAR.part" "$JAR"
fi
ls -la "$JAR"
