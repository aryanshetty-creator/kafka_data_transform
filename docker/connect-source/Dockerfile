FROM confluentinc/cp-kafka-connect:7.5.0
# Install Debezium SQL Server connector manually to ensure Java 11 compatibility (Debezium 3+ requires Java 17)
RUN mkdir -p /usr/share/confluent-hub-components \
    && curl -sO https://repo1.maven.org/maven2/io/debezium/debezium-connector-sqlserver/2.5.0.Final/debezium-connector-sqlserver-2.5.0.Final-plugin.tar.gz \
    && tar -xzf debezium-connector-sqlserver-2.5.0.Final-plugin.tar.gz -C /usr/share/confluent-hub-components/ \
    && rm debezium-connector-sqlserver-2.5.0.Final-plugin.tar.gz
ENV CONNECT_PLUGIN_PATH="/usr/share/confluent-hub-components"
