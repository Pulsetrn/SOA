FROM grafana/grafana:11.6.2

ENV GF_PATHS_PLUGINS=/opt/grafana/plugins
USER root
RUN mkdir -p "$GF_PATHS_PLUGINS" \
    && chown grafana:root "$GF_PATHS_PLUGINS"
USER grafana
RUN grafana cli --pluginsDir "$GF_PATHS_PLUGINS" plugins install grafana-clickhouse-datasource 4.15.0
