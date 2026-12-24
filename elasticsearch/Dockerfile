# 학습용 Elasticsearch 이미지. 공식 이미지에 한국어 형태소 분석 플러그인(nori)만 얹는다 (03장).
FROM docker.elastic.co/elasticsearch/elasticsearch:9.6.0
RUN bin/elasticsearch-plugin install --batch analysis-nori
