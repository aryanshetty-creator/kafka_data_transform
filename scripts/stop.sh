#!/usr/bin/env bash
# ============================================
# Stop the SQL Server + Kafka CDC System
# ============================================

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_DIR"

GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${RED}🛑 Stopping SQL Server + Kafka CDC System${NC}"
echo "=================================================="

docker compose down

echo ""
echo -e "${GREEN}✅ All containers stopped.${NC}"
echo ""
echo "To also remove stored data (volumes), run:"
echo "  docker compose down -v"
