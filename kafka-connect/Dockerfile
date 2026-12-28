# Debezium Connect 이미지 + Groovy (07장 Filter/ContentBasedRouter SMT 의 스크립트 엔진).
# 이미지의 /kafka/external_libs/debezium-scripting 에는 debezium-scripting jar 만 있고 언어 런타임은 사용자가 넣어야 한다.
# ENABLE_DEBEZIUM_SCRIPTING=true 면 entrypoint 가 이 디렉터리의 *.jar 를 모든 커넥터 플러그인 디렉터리에 심링크한다.
FROM quay.io/debezium/connect:3.8.0.Final
ARG GROOVY_VERSION=4.0.32
RUN cd /kafka/external_libs/debezium-scripting && \
    for a in groovy groovy-json groovy-jsr223; do \
      curl -fsSL -o ${a}-${GROOVY_VERSION}.jar https://repo1.maven.org/maven2/org/apache/groovy/${a}/${GROOVY_VERSION}/${a}-${GROOVY_VERSION}.jar; \
    done
