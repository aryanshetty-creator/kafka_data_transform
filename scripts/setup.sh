#!/usr/bin/env bash
# ============================================
# Setup script for SQL Server + Kafka CDC System
# Distributed Debezium + Azure Blob Sink
# ============================================

set -e

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_DIR"

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
RED='\033[0;31m'
NC='\033[0m'

SOURCE_CONNECTOR_NAME="sqlserver-cdc-connector"
SINK_CONNECTOR_NAME="azure-blob-sink-connector"

wait_for_connector_running() {
    local port="$1"
    local connector_name="$2"
    local label="$3"
    local max_retries=12
    local retry_count=0
    local status=""

    echo -e "${YELLOW}⏳ Waiting for ${label} to reach RUNNING...${NC}"
    until [ $retry_count -ge $max_retries ]; do
        status=$(curl -s "http://localhost:${port}/connectors/${connector_name}/status" 2>/dev/null || true)
        if echo "$status" | python3 -c "import sys, json; data = json.load(sys.stdin); connector_state = data.get('connector', {}).get('state'); task_states = [task.get('state') for task in data.get('tasks', [])]; ok = connector_state == 'RUNNING' and (not task_states or all(state == 'RUNNING' for state in task_states)); sys.exit(0 if ok else 1)" 2>/dev/null; then
            echo -e "${GREEN}✅ ${label} is RUNNING${NC}"
            return 0
        fi
        retry_count=$((retry_count + 1))
        echo "  Attempt $retry_count/$max_retries - connector not RUNNING yet..."
        sleep 5
    done

    echo -e "${RED}❌ ${label} did not reach RUNNING${NC}"
    echo "Status payload:"
    echo "$status" | python3 -m json.tool 2>/dev/null || echo "$status"
    return 1
}

echo -e "${GREEN}🚀 Starting SQL Server + Kafka CDC System${NC}"
echo "=================================================="

# ---- Step 1: Tear down old containers ----
echo -e "${YELLOW}🧹 Cleaning up old containers...${NC}"
docker compose down --remove-orphans 2>/dev/null || true

# ---- Step 2: Build and start everything ----
echo -e "${YELLOW}📦 Building and starting all services...${NC}"
docker compose up -d --build

# ---- Step 3: Wait for SQL Server to be healthy ----
echo -e "${YELLOW}⏳ Waiting for SQL Server to be ready...${NC}"
MAX_RETRIES=30
RETRY_COUNT=0
until docker exec sqlserver /opt/mssql-tools18/bin/sqlcmd \
    -S localhost -U sa -P 'YourStrong@Passw0rd' -No \
    -Q "SELECT 1" &>/dev/null; do
    RETRY_COUNT=$((RETRY_COUNT + 1))
    if [ $RETRY_COUNT -ge $MAX_RETRIES ]; then
        echo -e "${RED}❌ SQL Server did not become ready after ${MAX_RETRIES} attempts${NC}"
        echo "Check logs with: docker logs sqlserver"
        exit 1
    fi
    echo "  Attempt $RETRY_COUNT/$MAX_RETRIES - SQL Server not ready yet..."
    sleep 3
done
echo -e "${GREEN}✅ SQL Server is ready!${NC}"

# ---- Step 4: Run SQL init script ----
echo -e "${YELLOW}📋 Running database initialization (CDC_Demo + CDC setup)...${NC}"
docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd \
    -S localhost -U sa -P 'YourStrong@Passw0rd' -No \
    -i /init-sqlserver.sql
echo -e "${GREEN}✅ Database initialized with CDC enabled!${NC}"

# ---- Step 5: Wait for Source Connect (Debezium) to be ready ----
echo -e "${YELLOW}⏳ Waiting for Source Connect (Debezium) on port 8083...${NC}"
MAX_RETRIES=40
RETRY_COUNT=0
until curl -s http://localhost:8083/ &>/dev/null; do
    RETRY_COUNT=$((RETRY_COUNT + 1))
    if [ $RETRY_COUNT -ge $MAX_RETRIES ]; then
        echo -e "${RED}❌ Source Connect did not start. Check logs:${NC}"
        echo "  docker logs connect-source --tail 50"
        exit 1
    fi
    echo "  Attempt $RETRY_COUNT/$MAX_RETRIES - Source Connect not ready yet..."
    sleep 5
done
echo -e "${GREEN}✅ Source Connect (Debezium) is running!${NC}"

# ---- Step 6: Register Debezium source connector ----
echo -e "${YELLOW}🔌 Registering Debezium SQL Server source connector...${NC}"
# Delete old connector if it exists (ignore errors)
curl -s -X DELETE "http://localhost:8083/connectors/${SOURCE_CONNECTOR_NAME}" 2>/dev/null || true
sleep 2

RESPONSE=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8083/connectors \
    -H "Content-Type: application/json" \
    -d @configs/debezium-connector.json)

if [ "$RESPONSE" = "201" ] || [ "$RESPONSE" = "200" ]; then
    echo -e "${GREEN}✅ Debezium source connector registered!${NC}"
else
    echo -e "${RED}❌ Failed to register source connector (HTTP $RESPONSE)${NC}"
    echo "Response body:"
    curl -s -X POST http://localhost:8083/connectors \
        -H "Content-Type: application/json" \
        -d @configs/debezium-connector.json
    echo ""
    exit 1
fi

wait_for_connector_running 8083 "$SOURCE_CONNECTOR_NAME" "Debezium source connector"

# ---- Step 7: Wait for Sink Connect (Azure Blob) to be ready ----
echo -e "${YELLOW}⏳ Waiting for Sink Connect (Azure Blob) on port 8084...${NC}"
MAX_RETRIES=40
RETRY_COUNT=0
until curl -s http://localhost:8084/ &>/dev/null; do
    RETRY_COUNT=$((RETRY_COUNT + 1))
    if [ $RETRY_COUNT -ge $MAX_RETRIES ]; then
        echo -e "${RED}❌ Sink Connect did not start. Check logs:${NC}"
        echo "  docker logs connect-sink --tail 50"
        exit 1
    fi
    echo "  Attempt $RETRY_COUNT/$MAX_RETRIES - Sink Connect not ready yet..."
    sleep 5
done
echo -e "${GREEN}✅ Sink Connect (Azure Blob) is running!${NC}"

# ---- Step 8: Register Azure Blob sink connector ----
echo -e "${YELLOW}🔌 Registering Azure Blob Storage sink connector...${NC}"
# Delete old connector if it exists (ignore errors)
curl -s -X DELETE "http://localhost:8084/connectors/${SINK_CONNECTOR_NAME}" 2>/dev/null || true
sleep 2

RESPONSE=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8084/connectors \
    -H "Content-Type: application/json" \
    -d @configs/blob-sink-connector.json)

if [ "$RESPONSE" = "201" ] || [ "$RESPONSE" = "200" ]; then
    echo -e "${GREEN}✅ Azure Blob sink connector registered!${NC}"
else
    echo -e "${RED}❌ Failed to register sink connector (HTTP $RESPONSE)${NC}"
    echo "Response body:"
    curl -s -X POST http://localhost:8084/connectors \
        -H "Content-Type: application/json" \
        -d @configs/blob-sink-connector.json
    echo ""
    exit 1
fi

wait_for_connector_running 8084 "$SINK_CONNECTOR_NAME" "Azure Blob sink connector"

# ---- Step 9: Verify everything ----
echo ""
echo -e "${YELLOW}🔍 Verifying connector status...${NC}"
echo -e "  ${CYAN}Source connector status:${NC}"
curl -s "http://localhost:8083/connectors/${SOURCE_CONNECTOR_NAME}/status" | python3 -m json.tool 2>/dev/null || echo "  (none or error)"

echo -e "  ${CYAN}Sink connector status:${NC}"
curl -s "http://localhost:8084/connectors/${SINK_CONNECTOR_NAME}/status" | python3 -m json.tool 2>/dev/null || echo "  (none or error)"

# ---- Done ----
echo ""
echo -e "${GREEN}🎉 System is ready!${NC}"
echo "=================================================="
echo -e "${CYAN}📊 Kafka UI:              http://localhost:8080${NC}"
echo -e "${CYAN}🔌 Source Connect (Debezium): http://localhost:8083${NC}"
echo -e "${CYAN}🔌 Sink Connect (Blob):       http://localhost:8084${NC}"
echo -e "${CYAN}🗄️  SQL Server:            localhost:1433 (sa/YourStrong@Passw0rd)${NC}"
echo ""
echo -e "${YELLOW}📝 Next Steps:${NC}"
echo "  1. Open Kafka UI at http://localhost:8080"
echo "  2. Run: bash scripts/test-cdc.sh  (to test CDC)"
echo "  3. Look for topic: cdc-demo.CDC_Demo.dbo.Users"
echo ""
echo -e "🛑 To stop: ${RED}bash scripts/stop.sh${NC}"
