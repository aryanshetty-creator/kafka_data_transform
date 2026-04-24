#!/usr/bin/env bash
# ============================================
# Test CDC - Insert a row and verify it appears in Kafka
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

echo -e "${GREEN}🧪 Testing CDC (Change Data Capture)${NC}"
echo "=================================================="

# ---- Step 1: Check connector statuses ----
echo -e "${YELLOW}🔍 Checking connector status...${NC}"
SOURCE_CONNECTOR_STATE=$(curl -s "http://localhost:8083/connectors/${SOURCE_CONNECTOR_NAME}/status" \
    | python3 -c "import sys,json; print(json.load(sys.stdin)['connector']['state'])" 2>/dev/null || echo "UNKNOWN")

if [ "$SOURCE_CONNECTOR_STATE" != "RUNNING" ]; then
    echo -e "${RED}❌ Source connector is not RUNNING (state: $SOURCE_CONNECTOR_STATE)${NC}"
    echo "Run 'bash scripts/setup.sh' first"
    exit 1
fi
echo -e "${GREEN}✅ Source connector is RUNNING${NC}"

SINK_CONNECTOR_STATE=$(curl -s "http://localhost:8084/connectors/${SINK_CONNECTOR_NAME}/status" \
    | python3 -c "import sys,json; print(json.load(sys.stdin)['connector']['state'])" 2>/dev/null || echo "UNKNOWN")

if [ "$SINK_CONNECTOR_STATE" != "RUNNING" ]; then
    echo -e "${RED}❌ Sink connector is not RUNNING (state: $SINK_CONNECTOR_STATE)${NC}"
    echo "Run 'bash scripts/setup.sh' first"
    exit 1
fi
echo -e "${GREEN}✅ Sink connector is RUNNING${NC}"

# ---- Step 2: Generate a unique test row ----
RANDOM_ID=$RANDOM
NAME="Test User $RANDOM_ID"

echo -e "${YELLOW}📝 Inserting test row...${NC}"
echo "  Name:   $NAME"

docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd \
    -S localhost -U sa -P 'YourStrong@Passw0rd' -d CDC_Demo -No \
    -Q "INSERT INTO dbo.Users (Name) VALUES ('$NAME');"

echo -e "${GREEN}✅ Row inserted!${NC}"

# ---- Step 3: Wait for CDC to propagate ----
echo -e "${YELLOW}⏳ Waiting 5 seconds for CDC event to propagate...${NC}"
sleep 5

# ---- Step 4: Check Kafka topic exists ----
echo -e "${YELLOW}🔍 Checking Kafka topics...${NC}"
TOPICS=$(docker exec kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --list 2>/dev/null || true)

CDC_TOPIC="cdc-demo.CDC_Demo.dbo.Users"
if echo "$TOPICS" | grep -q "$CDC_TOPIC"; then
    echo -e "${GREEN}✅ CDC topic found: $CDC_TOPIC${NC}"
else
    echo -e "${YELLOW}⚠️  CDC topic '$CDC_TOPIC' not found yet${NC}"
    echo "Available topics:"
    echo "$TOPICS" | head -20
    echo ""
    echo "It may take a few more seconds. Check Kafka UI at http://localhost:8080"
fi

# ---- Step 5: Read latest message from the topic ----
echo ""
echo -e "${YELLOW}📬 Reading latest CDC events from Kafka...${NC}"
echo "  (will timeout after 10 seconds)"
echo ""

docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic "$CDC_TOPIC" \
    --from-beginning \
    --max-messages 5 \
    --timeout-ms 10000 2>/dev/null | python3 -m json.tool 2>/dev/null || \
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic "$CDC_TOPIC" \
    --from-beginning \
    --max-messages 5 \
    --timeout-ms 10000 2>/dev/null || echo "(no messages yet or topic not available)"

echo ""
echo -e "${GREEN}🎉 Test complete!${NC}"
echo "=================================================="
echo -e "${CYAN}📊 Open Kafka UI to see the full CDC events: http://localhost:8080${NC}"
echo -e "${CYAN}   Look for topic: $CDC_TOPIC${NC}"

# ---- Additional: show what's in the table ----
echo ""
echo -e "${YELLOW}📋 Current rows in dbo.Users:${NC}"
docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd \
    -S localhost -U sa -P 'YourStrong@Passw0rd' -No \
    -Q "USE CDC_Demo; SELECT UserID, Name FROM dbo.Users ORDER BY UserID;"
