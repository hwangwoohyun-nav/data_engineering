#!/bin/sh
set -e
cat > /etc/nslcd.conf <<CONF
uid nslcd
gid nslcd
uri ${LDAP_URI:-ldap://ldap}
base ${LDAP_BASE:-dc=learn,dc=local}
base passwd ou=people,${LDAP_BASE:-dc=learn,dc=local}
base group ou=groups,${LDAP_BASE:-dc=learn,dc=local}
filter passwd (objectClass=posixAccount)
filter group (objectClass=posixGroup)
${LDAP_BINDDN:+binddn $LDAP_BINDDN}
${LDAP_BINDPW:+bindpw $LDAP_BINDPW}
CONF
chmod 640 /etc/nslcd.conf; chown root:nslcd /etc/nslcd.conf
mkdir -p /run/nslcd && chown nslcd:nslcd /run/nslcd
nslcd -d 2>&1 &
exec /usr/sbin/sshd -D -e
