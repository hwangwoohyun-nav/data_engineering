# 학습용 OpenSearch 이미지. 공식 이미지(보안/k-NN/ISM/SQL/alerting 등 번들 플러그인 포함) 에 한국어 형태소 분석 플러그인(nori) 만 얹는다 (03장).
FROM opensearchproject/opensearch:3.10.1
RUN bin/opensearch-plugin install --batch analysis-nori
# 15장 스냅샷 저장소: 이미지에 디렉터리를 미리 만들어 두면 named volume 이 opensearch 소유로 생성된다 (없으면 root 소유라 cannot create blob store)
RUN mkdir -p /usr/share/opensearch/snapshots
