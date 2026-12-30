#!/bin/sh
# 첫 기동 때 realm DB 를 만들고(마스터 키는 stash 파일에), 관리자/실습 프린시펄을 넣은 뒤 krb5kdc 와 kadmind 를 띄운다.
# 설정 파일은 compose 가 /etc/krb5.conf, /etc/krb5kdc/kdc.conf, /etc/krb5kdc/kadm5.acl 로 마운트한다.
set -eu
REALM="${KRB_REALM:-LEARN.LOCAL}"
DB=/var/lib/krb5kdc/principal
ROLE="${KDC_ROLE:-primary}"

if [ "$ROLE" = "replica" ]; then
  # 09장: kprop 으로 받은 덤프를 kpropd 가 kdb5_util load 한다. DB 가 올 때까지 KDC 는 stash 만 가지고 기다린다.
  if [ ! -f /var/lib/krb5kdc/stash ]; then
    kdb5_util stash -P "$KRB_MASTER_PASSWORD"
  fi
  kpropd -S -d &
  until [ -f "$DB" ]; do sleep 1; done
  exec krb5kdc -n -r "$REALM"
fi

if [ ! -f "$DB" ]; then
  echo "== creating realm $REALM"
  kdb5_util create -s -r "$REALM" -P "$KRB_MASTER_PASSWORD"
  kadmin.local -r "$REALM" -q "addprinc -pw $KRB_ADMIN_PASSWORD admin/admin"
  kadmin.local -r "$REALM" -q "addprinc -pw $KRB_USER_PASSWORD alice"
  kadmin.local -r "$REALM" -q "addprinc -pw $KRB_USER_PASSWORD bob"
  kadmin.local -r "$REALM" -q "addprinc -randkey host/$(hostname)"
  kadmin.local -r "$REALM" -q "ktadd -k /etc/krb5.keytab host/$(hostname)"
fi

krb5kdc -n -r "$REALM" &
exec kadmind -nofork -r "$REALM"
