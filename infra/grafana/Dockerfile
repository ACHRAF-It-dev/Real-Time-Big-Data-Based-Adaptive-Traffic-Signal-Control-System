FROM grafana/grafana:11.3.0
# Pre-bake the official ClickHouse datasource plugin so container startup works offline
RUN grafana cli plugins install grafana-clickhouse-datasource
