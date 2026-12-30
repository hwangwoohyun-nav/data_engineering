#!/bin/sh
# 첫 기동: cn=config 를 slapd.ldif 로, dc=learn,dc=local 을 base.ldif 로 만든다 (볼륨에 남으면 건너뛴다).
# 자체 서명 CA + 서버 인증서를 만들어 ldaps:// 도 처음부터 연다 (09장).
set -e
CONF=/etc/ldap/slapd.d
DATA=/var/lib/ldap
CERTS=/etc/ldap/certs
HOSTNAME_FQDN=${LDAP_HOSTNAME:-$(hostname)}

if [ ! -f "$CERTS/server.crt" ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=learn-ldap-ca" \
    -keyout "$CERTS/ca.key" -out "$CERTS/ca.crt" 2>/dev/null
  openssl req -newkey rsa:2048 -nodes -subj "/CN=$HOSTNAME_FQDN" \
    -keyout "$CERTS/server.key" -out "$CERTS/server.csr" 2>/dev/null
  printf "subjectAltName=DNS:%s,DNS:localhost,IP:127.0.0.1\n" "$HOSTNAME_FQDN" > "$CERTS/san.cnf"
  openssl x509 -req -in "$CERTS/server.csr" -CA "$CERTS/ca.crt" -CAkey "$CERTS/ca.key" -CAcreateserial \
    -days 3650 -extfile "$CERTS/san.cnf" -out "$CERTS/server.crt" 2>/dev/null
  chown -R openldap:openldap "$CERTS"
  chmod 600 "$CERTS/server.key" "$CERTS/ca.key"
fi

if [ ! -f "$CONF/cn=config.ldif" ]; then
  ROOTPW=$(slappasswd -s "${LDAP_ADMIN_PASSWORD:-learn-ldap-pw0}")
  USERPW=$(slappasswd -s "${LDAP_USER_PASSWORD:-learn-user-pw0}")
  sed -e "s|@ROOTPW@|$ROOTPW|g" -e "s|@SERVERID@|${LDAP_SERVER_ID:-1}|g" /init/slapd.ldif > /tmp/slapd.ldif
  sed -e "s|@USERPW@|$USERPW|g" /init/base.ldif > /tmp/base.ldif
  mkdir -p "$CONF" "$DATA"
  slapadd -n0 -F "$CONF" -l /tmp/slapd.ldif
  if [ "${LDAP_SEED:-yes}" = "yes" ]; then
    slapadd -n1 -F "$CONF" -l /tmp/base.ldif
  fi
  chown -R openldap:openldap "$CONF" "$DATA"
  rm -f /tmp/slapd.ldif /tmp/base.ldif
fi

exec slapd -h "${LDAP_URLS:-ldap:/// ldaps:/// ldapi:///}" -F "$CONF" -u openldap -g openldap -d "${LDAP_DEBUG:-stats}"
