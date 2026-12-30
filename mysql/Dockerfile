# 공식 mysql 이미지는 "server-minimal" RPM 이라 innochecksum/ibd2sdi/mysqlbinlog/mysqlslap 같은 도구가 없다.
# 같은 버전의 client/server RPM 에서 바이너리만 꺼내 넣는다 (서버 자체는 그대로).
#   docker compose build   (또는 docker compose up -d --build)
FROM mysql:26.10.0.1
ARG MYSQL_RPM_VERSION=26.10.0.1-1.el9
RUN microdnf install -y --nodocs cpio >/dev/null && microdnf clean all \
 && cd /tmp && B=https://repo.mysql.com/yum/mysql-innovation-community/el/9/x86_64 \
 && for p in mysql-community-client mysql-community-server; do curl -fsS -o $p.rpm $B/$p-$MYSQL_RPM_VERSION.x86_64.rpm; done \
 && mkdir x && cd x \
 && for p in mysql-community-client mysql-community-server; do rpm2cpio ../$p.rpm | cpio -idm --quiet "./usr/bin/*"; done \
 && for t in innochecksum ibd2sdi mysqlbinlog mysqlslap mysqlcheck mysqlimport mysqlshow mysqldumpslow perror my_print_defaults; do cp usr/bin/$t /usr/bin/$t; done \
 && cd / && rm -rf /tmp/x /tmp/*.rpm
