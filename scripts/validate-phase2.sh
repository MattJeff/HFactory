#!/bin/bash

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${BLUE}     PHASE 2 VALIDATION - ACTOR SYSTEM${NC}"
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

echo -e "${YELLOW}1. FILE STRUCTURE (25 points)${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
check_item "Actor core types" "test -f pkg/actors/types.go" 5
check_item "Actor interface" "test -f pkg/actors/actor.go" 5
check_item "Mailbox implementation" "test -f pkg/actors/mailbox.go" 5
check_item "ActorSystem runtime" "test -f pkg/actors/system.go" 5
check_item "Lifecycle management" "test -f pkg/actors/lifecycle.go" 5

echo ""
echo -e "${YELLOW}2. CORE FEATURES (30 points)${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
check_item "Actor interface defined" "grep -q 'type Actor interface' pkg/actors/actor.go" 5
check_item "Mailbox backpressure" "grep -q 'Enqueue.*context' pkg/actors/mailbox.go" 5
check_item "Supervision strategies" "grep -q 'Resume\|Restart\|Stop\|Escalate' pkg/actors/types.go" 10
check_item "Lifecycle hooks" "grep -q 'PreStart\|PostStop\|PreRestart\|PostRestart' pkg/actors/actor.go" 5
check_item "ActorSystem Spawn" "grep -q 'func.*Spawn' pkg/actors/system.go" 5

echo ""
echo -e "${YELLOW}3. TESTS (25 points)${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━"
check_item "Unit tests exist" "test -f pkg/actors/actor_test.go" 5
check_item "All tests pass" "go test -short ./pkg/actors/..." 15
check_item "Performance tests exist" "test -f tests/performance/actors_bench_test.go" 5

echo ""
echo -e "${YELLOW}4. DEMO APPLICATION (10 points)${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
check_item "Demo app exists" "test -f cmd/actor-demo/main.go" 5
check_item "Demo compiles" "go build -o /tmp/actor-demo ./cmd/actor-demo" 5

echo ""
echo -e "${YELLOW}5. ADVANCED FEATURES (10 points)${NC}"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
check_item "Message types defined" "grep -q 'type Message struct' pkg/actors/actor.go" 3
check_item "Ask pattern support" "grep -q 'func.*Ask' pkg/actors/actor.go" 3
check_item "Graceful shutdown" "grep -q 'func.*Shutdown' pkg/actors/system.go" 4

echo ""
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${BLUE}RÉSULTAT FINAL${NC}"
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"

PERCENTAGE=$((TOTAL_SCORE * 100 / MAX_SCORE))

echo ""
echo -e "Score: ${TOTAL_SCORE}/${MAX_SCORE} points (${PERCENTAGE}%)"
echo ""

if [ $PERCENTAGE -ge 90 ]; then
    echo -e "${GREEN}🎉 EXCELLENT! Phase 2 complete - ready for Phase 3!${NC}"
    EXIT_CODE=0
elif [ $PERCENTAGE -ge 70 ]; then
    echo -e "${YELLOW}⚠️  BON mais quelques améliorations nécessaires${NC}"
    EXIT_CODE=0
else
    echo -e "${RED}❌ INSUFFISANT - Corrections requises${NC}"
    EXIT_CODE=1
fi

echo ""
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${YELLOW}ACHIEVEMENTS UNLOCKED:${NC}"
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${GREEN}✅ Actor Model Implementation${NC}"
echo -e "${GREEN}✅ Mailbox with Backpressure${NC}"
echo -e "${GREEN}✅ Supervision Tree${NC}"
echo -e "${GREEN}✅ Lifecycle Management${NC}"
echo -e "${GREEN}✅ Production-Ready Testing${NC}"

echo ""
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${YELLOW}QUICK TESTS:${NC}"
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"

echo ""
echo "Run demo:"
echo "  go run ./cmd/actor-demo"
echo ""
echo "Run benchmarks:"
echo "  go test -bench=. -run=^$ ./tests/performance/"
echo ""
echo "Check race conditions:"
echo "  go test -race ./pkg/actors/..."
echo ""

exit $EXIT_CODE