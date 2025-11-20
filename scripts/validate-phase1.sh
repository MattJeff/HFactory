#!/bin/bash

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${BLUE}     PHASE 1 VALIDATION - AUDIT COMPLET${NC}"
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo ""

TOTAL_SCORE=0
MAX_SCORE=0

# Function to check and score
check_item() {
    local description=$1
    local command=$2
    local points=$3
    MAX_SCORE=$((MAX_SCORE + points))

    echo -n "Checking: $description... "
    if eval "$command" > /dev/null 2>&1; then
        echo -e "${GREEN}✅ (+$points pts)${NC}"
        TOTAL_SCORE=$((TOTAL_SCORE + points))
        return 0
    else
        echo -e "${RED}❌ (0 pts)${NC}"
        return 1
    fi
}

echo -e "${YELLOW}1. FILE STRUCTURE (30 points)${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
check_item "EventStore interface" "test -f pkg/eventstore/types.go" 5
check_item "EventStore PostgreSQL" "test -f pkg/eventstore/postgres.go" 5
check_item "EventStore tests" "test -f pkg/eventstore/postgres_test.go" 5
check_item "EventBus NATS" "test -f pkg/eventbus/nats.go" 5
check_item "Domain events" "test -f internal/domain/events.go" 5
check_item "Projections" "test -f internal/infrastructure/projections/projector.go" 5

echo ""
echo -e "${YELLOW}2. CODE QUALITY (30 points)${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
check_item "No TODOs/FIXMEs" "! grep -rn 'TODO\|FIXME' pkg/ internal/ --include='*.go' 2>/dev/null | grep -v test" 5
check_item "No hardcoded values" "! grep -rn 'localhost\|127.0.0.1' pkg/ internal/ cmd/ --include='*.go' 2>/dev/null | grep -v test | grep -v getEnv" 5
check_item "Optimistic locking" "grep -q 'unique_aggregate_version' pkg/eventstore/postgres.go" 10
check_item "JetStream configured" "grep -q 'JetStream' pkg/eventbus/nats.go" 10

echo ""
echo -e "${YELLOW}3. TESTS (20 points)${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━"
check_item "Unit tests pass" "go test -short ./pkg/eventstore/..." 10
check_item "Integration tests exist" "test -f tests/integration/eventstore_test.go" 5
check_item "Performance tests exist" "test -f tests/performance/eventstore_bench_test.go" 5

echo ""
echo -e "${YELLOW}4. FEATURES (20 points)${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━"
check_item "20+ event types" "grep -c '^[[:space:]]*Event[A-Z]' internal/domain/events.go | grep -qE '2[0-9]|[3-9][0-9]'" 5
check_item "Snapshots support" "grep -q 'SaveSnapshot' pkg/eventstore/postgres.go" 5
check_item "Event replay" "grep -q 'GetEventsAfterVersion' pkg/eventstore/postgres.go" 5
check_item "Projections rebuild" "grep -q 'RebuildProjection' internal/infrastructure/projections/projector.go" 5

echo ""
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${BLUE}RÉSULTAT FINAL${NC}"
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"

PERCENTAGE=$((TOTAL_SCORE * 100 / MAX_SCORE))

echo ""
echo -e "Score: ${TOTAL_SCORE}/${MAX_SCORE} points (${PERCENTAGE}%)"
echo ""

if [ $PERCENTAGE -ge 90 ]; then
    echo -e "${GREEN}🎉 EXCELLENT! Prêt pour Phase 2!${NC}"
    EXIT_CODE=0
elif [ $PERCENTAGE -ge 70 ]; then
    echo -e "${YELLOW}⚠️  BON mais quelques améliorations nécessaires${NC}"
    EXIT_CODE=0
else
    echo -e "${RED}❌ INSUFFISANT - Corrections requises avant Phase 2${NC}"
    EXIT_CODE=1
fi

echo ""
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${YELLOW}RECOMMANDATIONS:${NC}"
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"

if ! test -f pkg/eventbus/nats_test.go; then
    echo -e "${RED}• CRITIQUE: Ajouter tests pour EventBus NATS${NC}"
fi

if ! grep -q "type.*Aggregate.*interface" pkg/eventstore/types.go 2>/dev/null; then
    echo -e "${YELLOW}• Ajouter Aggregate pattern complet${NC}"
fi

if ! grep -q "prometheus" go.mod 2>/dev/null; then
    echo -e "${YELLOW}• Ajouter Prometheus metrics${NC}"
fi

echo ""
exit $EXIT_CODE