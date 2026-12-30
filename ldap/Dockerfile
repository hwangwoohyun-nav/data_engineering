# Debian trixie 의 OpenLDAP 2.6.10 (slapd + ldap-utils). 공식 OpenLDAP 이미지는 없고 osixia/bitnami 는 낡았거나 유료화돼 직접 빌드한다.
FROM debian:trixie-slim
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
 && apt-get install -y --no-install-recommends slapd ldap-utils openssl ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && rm -rf /etc/ldap/slapd.d/* /var/lib/ldap/* \
 && mkdir -p /run/slapd /etc/ldap/certs && chown openldap:openldap /run/slapd /etc/ldap/certs
COPY config/ /init/
COPY scripts/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
EXPOSE 389 636
ENTRYPOINT ["/entrypoint.sh"]
