# 14장: LDAP 계정으로 로그인하는 리눅스 클라이언트 (nslcd + libnss-ldapd + libpam-ldapd + sshd)
FROM debian:trixie-slim
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
      nslcd libnss-ldapd libpam-ldapd ldap-utils openssh-server sshpass sudo ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /run/sshd /run/nslcd \
    && sed -i 's/^passwd:.*/passwd:         files ldap/; s/^group:.*/group:          files ldap/; s/^shadow:.*/shadow:         files ldap/' /etc/nsswitch.conf \
    && sed -i 's/^#\?PasswordAuthentication.*/PasswordAuthentication yes/; s/^#\?UsePAM.*/UsePAM yes/' /etc/ssh/sshd_config \
    && printf 'AuthorizedKeysCommand /usr/local/bin/ldap-keys %%u\nAuthorizedKeysCommandUser nobody\nPerSourcePenalties no\n' >> /etc/ssh/sshd_config \
    && printf 'session required pam_mkhomedir.so skel=/etc/skel umask=0077\n' >> /etc/pam.d/common-session
COPY ldap-keys /usr/local/bin/ldap-keys
COPY entrypoint.sh /entrypoint.sh
RUN chmod 755 /usr/local/bin/ldap-keys /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]
