FROM confluentinc/cp-server-connect-base:7.5.0
USER root
# Install a pinned Azure Blob Storage Sink Connector version that matches this stack.
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-azure-blob-storage:2.2.0
# Install JMX Prometheus exporter for monitoring
RUN mkdir -p /opt/jmx-exporter \
    && curl -sL https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.17.2/jmx_prometheus_javaagent-0.17.2.jar \
    -o /opt/jmx-exporter/jmx_prometheus_javaagent.jar
# Keep both the platform jars and the installed connector on the plugin path.
ENV CONNECT_PLUGIN_PATH="/usr/share/java,/usr/share/confluent-hub-components"
