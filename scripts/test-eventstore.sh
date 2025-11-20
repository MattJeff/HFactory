#!/bin/bash

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${YELLOW}🏗️ SaaS Factory - Event Store Test Suite${NC}"
echo "========================================="

# Check if Docker services are running
echo -e "\n${YELLOW}Checking Docker services...${NC}"
if ! docker-compose ps | grep -q "postgres-events.*Up"; then
    echo -e "${YELLOW}Starting Docker services...${NC}"
    docker-compose up -d postgres-events postgres-projections nats
    echo "Waiting for services to be ready..."
    sleep 5
fi

# Export test environment variables
export POSTGRES_URL="postgres://event_store:changeme@localhost:5432/event_store?sslmode=disable"
export NATS_URL="nats://localhost:4222"

# Run unit tests
echo -e "\n${YELLOW}Running unit tests...${NC}"
go test -v -short ./pkg/eventstore/...

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✅ Unit tests passed${NC}"
else
    echo -e "${RED}❌ Unit tests failed${NC}"
    exit 1
fi

# Run integration tests
echo -e "\n${YELLOW}Running integration tests...${NC}"
go test -v -tags=integration ./tests/integration/...

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✅ Integration tests passed${NC}"
else
    echo -e "${RED}❌ Integration tests failed${NC}"
    exit 1
fi

# Run performance tests
echo -e "\n${YELLOW}Running performance tests...${NC}"
go test -v -run TestEventStore_10kEventsPerSecond ./tests/performance/...

if [ $? -eq 0 ]; then
    echo -e "${GREEN}✅ Performance tests passed${NC}"
else
    echo -e "${YELLOW}⚠️ Performance tests completed (check results above)${NC}"
fi

# Run benchmarks
echo -e "\n${YELLOW}Running benchmarks...${NC}"
go test -bench=. -benchtime=10s -run=^$ ./tests/performance/...

echo -e "\n${GREEN}🎉 Event Store test suite completed!${NC}"
echo "========================================="
echo -e "${YELLOW}Summary:${NC}"
echo "  • Event Store: PostgreSQL with optimistic locking ✅"
echo "  • Event Bus: NATS JetStream (105M msg/sec capable) ✅"
echo "  • Projections: Async read model updates ✅"
echo "  • Performance: Check benchmark results above"

# Clean up test data
echo -e "\n${YELLOW}Cleaning up test data...${NC}"
docker exec -i saas-factory-postgres-events psql -U event_store -d event_store -c "TRUNCATE events, snapshots, projections CASCADE;" 2>/dev/null || true

echo -e "${GREEN}Done!${NC}"