#!/bin/sh
# 12장 Kerberos HDFS 준비: nn/hdfs, dn/hdfs, HTTP/hdfs, HTTP/localhost 프린시펄(randkey) 을 한 keytab(.kerberos/hdfs/hdfs.keytab) 에 뽑고,
# HTTPS_ONLY 에 필요한 자체 서명 keystore(.kerberos/hdfs/keystore.jks, SAN localhost/hdfs/127.0.0.1) 와 PEM(cert.pem) 을 만든다.
set -eu
cd "$(dirname "$0")/.."
mkdir -p .kerberos/hdfs
export KRB5_CONFIG="$PWD/config/krb5.conf"
KADMIN="${KADMIN:-$HOME/anaconda3/bin/kadmin}"
PW="${LEARN_KRB_ADMIN_PASSWORD:-learn-admin-pw0}"
for p in nn/hdfs dn/hdfs HTTP/hdfs HTTP/localhost; do
  "$KADMIN" -p admin/admin -w "$PW" -q "addprinc -randkey $p" >/dev/null 2>&1 || true
done
rm -f .kerberos/hdfs/hdfs.keytab
"$KADMIN" -p admin/admin -w "$PW" -q "ktadd -k .kerberos/hdfs/hdfs.keytab nn/hdfs dn/hdfs HTTP/hdfs HTTP/localhost"
chmod 644 .kerberos/hdfs/hdfs.keytab   # 컨테이너의 hadoop(uid 1001) 이 읽는다 (실습용)
if [ ! -f .kerberos/hdfs/keystore.jks ]; then
  SSLPW="${LEARN_HDFS_SSL_PASSWORD:-learn-ssl-pw0}"
  docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD/.kerberos/hdfs:/out" --entrypoint /opt/java/openjdk/bin/keytool apache/hadoop:3.5.0 \
    -genkeypair -alias hdfs -keyalg RSA -keysize 2048 -validity 3650 -dname CN=localhost \
    -ext SAN=dns:localhost,dns:hdfs,ip:127.0.0.1 -keystore /out/keystore.jks -storepass "$SSLPW" -keypass "$SSLPW" -noprompt
  docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp -v "$PWD/.kerberos/hdfs:/out" --entrypoint /opt/java/openjdk/bin/keytool apache/hadoop:3.5.0 \
    -exportcert -rfc -alias hdfs -keystore /out/keystore.jks -storepass "$SSLPW" -file /out/cert.pem
fi
mkdir -p .kerberos/hdfs/data && chmod 777 .kerberos/hdfs/data
