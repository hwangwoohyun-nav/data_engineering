#!/bin/sh
# kafka/localhost@LEARN.LOCAL 프린시펄을 만들고(있으면 키 회전) keytab 을 .kerberos/kafka/kafka.keytab 에 뽑는다 (Kafka 컨테이너가 /krb 로 마운트).
set -eu
cd "$(dirname "$0")/.."
mkdir -p .kerberos/kafka
export KRB5_CONFIG="$PWD/config/krb5.conf"
KADMIN="${KADMIN:-$HOME/anaconda3/bin/kadmin}"
PW="${LEARN_KRB_ADMIN_PASSWORD:-learn-admin-pw0}"
"$KADMIN" -p admin/admin -w "$PW" -q "addprinc -randkey kafka/localhost" >/dev/null 2>&1 || true
rm -f .kerberos/kafka/kafka.keytab
"$KADMIN" -p admin/admin -w "$PW" -q "ktadd -k .kerberos/kafka/kafka.keytab kafka/localhost"
chmod 644 .kerberos/kafka/kafka.keytab   # 컨테이너의 appuser(uid 1000) 가 읽어야 한다
