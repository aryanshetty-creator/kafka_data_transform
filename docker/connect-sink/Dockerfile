FROM confluentinc/cp-server-connect-base:7.5.0
# Install a pinned Azure Blob Storage Sink Connector version that matches this stack.
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-azure-blob-storage:2.2.0
# Keep both the platform jars and the installed connector on the plugin path.
ENV CONNECT_PLUGIN_PATH="/usr/share/java,/usr/share/confluent-hub-components"
