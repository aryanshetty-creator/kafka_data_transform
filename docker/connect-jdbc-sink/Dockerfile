FROM confluentinc/cp-kafka-connect:7.5.0
# Install JDBC Sink Connector
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.7.4
# Download Microsoft SQL Server JDBC driver
RUN curl -sL https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar \
    -o /usr/share/confluent-hub-components/confluentinc-kafka-connect-jdbc/lib/mssql-jdbc-12.4.2.jre11.jar
# Install Debezium SMT for ExtractNewRecordState (envelope unwrap)
RUN curl -sL https://repo1.maven.org/maven2/io/debezium/debezium-core/2.5.0.Final/debezium-core-2.5.0.Final.jar \
    -o /usr/share/confluent-hub-components/confluentinc-kafka-connect-jdbc/lib/debezium-core-2.5.0.Final.jar \
    && curl -sL https://repo1.maven.org/maven2/io/debezium/debezium-api/2.5.0.Final/debezium-api-2.5.0.Final.jar \
    -o /usr/share/confluent-hub-components/confluentinc-kafka-connect-jdbc/lib/debezium-api-2.5.0.Final.jar
ENV CONNECT_PLUGIN_PATH="/usr/share/java,/usr/share/confluent-hub-components"
