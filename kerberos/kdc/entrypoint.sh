#!/bin/sh
# 첫 기동 때 realm DB 를 만들고(마스터 키는 stash 파일에), 관리자/실습 프린시펄을 넣은 뒤 krb5kdc 와 kadmind 를 띄운다.
# 설정 파일은 compose 가 /etc/krb5.conf, /etc/krb5kdc/kdc.conf, /etc/krb5kdc/kadm5.acl 로 마운트한다.
set -eu
REALM="${KRB_REALM:-LEARN.LOCAL}"
DB=/var/lib/krb5kdc/principal
ROLE="${KDC_ROLE:-primary}"

if [ "$ROLE" = "replica" ]; then
  # 09장 복제본: 같은 마스터 비밀번호로 빈 DB+stash 를 만들고(마스터 키는 비밀번호+realm 에서 결정적으로 나온다),
  # primary 의 kadmin 으로 자기 host 프린시펄을 만들어 keytab 을 받은 뒤 kpropd 를 띄운다.
  # primary 가 kprop 으로 덤프를 보내면 kpropd 가 kdb5_util load 로 DB 를 갈아끼운다. 첫 덤프가 오면 KDC 를 띄운다.
  # /etc 는 컨테이너 파일시스템이라 재생성되면 사라진다 → keytab/acl 은 없을 때마다 다시 만든다
  if [ ! -f "$DB" ]; then
    kdb5_util create -s -r "$REALM" -P "$KRB_MASTER_PASSWORD"
  fi
  echo "host/kdc@$REALM" > /etc/krb5kdc/kpropd.acl
  if [ ! -f /etc/krb5.keytab ]; then
    kadmin -p admin/admin -w "$KRB_ADMIN_PASSWORD" -q "addprinc -randkey host/$(hostname)" || true
    kadmin -p admin/admin -w "$KRB_ADMIN_PASSWORD" -q "ktadd -k /etc/krb5.keytab host/$(hostname)"
  fi
  kpropd -S -d -P 754 &   # slim 이미지의 /etc/services 에 krb5_prop(754) 이 없다
  until [ -f /var/lib/krb5kdc/from_master ]; do sleep 1; done
  exec krb5kdc -n -r "$REALM"
fi

if [ ! -f "$DB" ]; then
  echo "== creating realm $REALM"
  kdb5_util create -s -r "$REALM" -P "$KRB_MASTER_PASSWORD"
  kadmin.local -r "$REALM" -q "addprinc -pw $KRB_ADMIN_PASSWORD admin/admin"
  kadmin.local -r "$REALM" -q "addprinc -pw $KRB_USER_PASSWORD alice"
  kadmin.local -r "$REALM" -q "addprinc -pw $KRB_USER_PASSWORD bob"
  kadmin.local -r "$REALM" -q "addprinc -randkey host/$(hostname)"
fi
if [ ! -f /etc/krb5.keytab ]; then
  # 컨테이너가 재생성되면 /etc 의 keytab 은 사라진다 (kprop 이 host/<hostname> 으로 인증한다)
  kadmin.local -r "$REALM" -q "ktadd -k /etc/krb5.keytab host/$(hostname)"
fi

krb5kdc -n -r "$REALM" &
exec kadmind -nofork -r "$REALM"
