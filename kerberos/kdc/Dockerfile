# 학습용 MIT Kerberos KDC (krb5kdc + kadmind + 클라이언트 CLI). debian trixie 의 krb5 1.21.
FROM debian:trixie-slim
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      krb5-kdc krb5-admin-server krb5-user krb5-kpropd netcat-openbsd faketime \
 && mkdir -p /etc/krb5.conf.d \
 && rm -rf /var/lib/apt/lists/*
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
# 88: AS/TGS (udp+tcp), 464: kpasswd, 749: kadmin, 754: kprop
EXPOSE 88/udp 88/tcp 464/udp 464/tcp 749/tcp 754/tcp
ENTRYPOINT ["/entrypoint.sh"]
