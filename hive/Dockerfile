# 학습용 Hive 이미지. 공식 이미지에 메타스토어 백엔드(PostgreSQL) JDBC 드라이버만 얹는다 (공식 compose 는 이 jar 를 호스트에서 bind mount 한다).
FROM apache/hive:4.2.1
ADD --chown=hive https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar /opt/hive/lib/postgres.jar
