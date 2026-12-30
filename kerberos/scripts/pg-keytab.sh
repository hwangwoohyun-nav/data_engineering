#!/bin/sh
# postgres/localhost@LEARN.LOCAL 프린시펄을 만들고(있으면 키 회전) keytab 을 .kerberos/pg/pg.keytab 에 뽑는다 (PostgreSQL 컨테이너가 /krb 로 마운트).
set -eu
cd "$(dirname "$0")/.."
mkdir -p .kerberos/pg
export KRB5_CONFIG="$PWD/config/krb5.conf"
KADMIN="${KADMIN:-$HOME/anaconda3/bin/kadmin}"
PW="${LEARN_KRB_ADMIN_PASSWORD:-learn-admin-pw0}"
"$KADMIN" -p admin/admin -w "$PW" -q "addprinc -randkey postgres/localhost" >/dev/null 2>&1 || true
rm -f .kerberos/pg/pg.keytab
"$KADMIN" -p admin/admin -w "$PW" -q "ktadd -k .kerberos/pg/pg.keytab postgres/localhost"
chmod 644 .kerberos/pg/pg.keytab   # 컨테이너의 postgres(uid 999) 가 읽어야 한다
