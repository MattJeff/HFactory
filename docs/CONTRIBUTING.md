# Contributing to SaaS Factory

Thank you for your interest in contributing to SaaS Factory! This document provides guidelines and instructions for contributing to the project.

## Code of Conduct

We are committed to providing a welcoming and inclusive environment. Please be respectful and constructive in all interactions.

## Getting Started

1. Fork the repository
2. Clone your fork: `git clone https://github.com/YOUR_USERNAME/saas-factory.git`
3. Add upstream remote: `git remote add upstream https://github.com/saas-factory/saas-factory.git`
4. Create a feature branch: `git checkout -b feature/your-feature-name`

## Development Setup

```bash
# Install dependencies
make setup

# Run tests to verify setup
make test

# Start local environment
make docker-up
make run
```

## Development Process

### 1. Pick an Issue

- Check existing issues or create a new one
- Comment on the issue to claim it
- Wait for maintainer approval before starting

### 2. Write Tests First (TDD)

We follow Test-Driven Development:

```go
// First write the test
func TestTrendHunter_ExtractTrends(t *testing.T) {
    // Test implementation
}

// Then implement the feature
func (h *TrendHunter) ExtractTrends() {
    // Feature implementation
}
```

### 3. Follow Go Best Practices

- Use `gofmt` and `goimports`
- Follow [Effective Go](https://golang.org/doc/effective_go.html)
- Write idiomatic Go code
- Add comments for exported functions

### 4. Maintain Test Coverage

- Minimum 80% coverage required
- Run `make coverage` to check
- Write unit and integration tests

### 5. Update Documentation

- Update README if needed
- Add/update API documentation
- Document architectural decisions

## Pull Request Process

### Before Submitting

- [ ] All tests pass: `make test`
- [ ] Linter passes: `make lint`
- [ ] Coverage > 80%: `make coverage`
- [ ] Code formatted: `make fmt`
- [ ] Documentation updated
- [ ] Commits are logical and atomic

### PR Template

```markdown
## Description
Brief description of changes

## Type of Change
- [ ] Bug fix
- [ ] New feature
- [ ] Breaking change
- [ ] Documentation update

## Testing
- [ ] Unit tests pass
- [ ] Integration tests pass
- [ ] Manual testing completed

## Checklist
- [ ] Code follows project style
- [ ] Self-review completed
- [ ] Comments added for complex logic
- [ ] Documentation updated
- [ ] No new warnings
```

### Review Process

1. Submit PR to `develop` branch
2. Automated CI/CD runs
3. Maintainer review (1-2 days)
4. Address feedback
5. Merge when approved

## Coding Standards

### Project Structure

```
cmd/        → Service entry points
internal/   → Private application code
pkg/        → Public libraries
```

### Naming Conventions

```go
// Interfaces
type Actor interface {}

// Structs
type TrendHunter struct {}

// Functions
func ExtractTrends() {}

// Constants
const MaxRetries = 3

// Errors
var ErrNotFound = errors.New("not found")
```

### Error Handling

```go
// Always check errors
result, err := doSomething()
if err != nil {
    return fmt.Errorf("failed to do something: %w", err)
}

// Use error wrapping
if err := validate(); err != nil {
    return fmt.Errorf("validation failed: %w", err)
}
```

### Logging

```go
// Use structured logging
log.WithFields(log.Fields{
    "agent": "TrendHunter",
    "action": "extract",
    "count": len(trends),
}).Info("Trends extracted successfully")

// Log levels
log.Debug()  // Detailed information
log.Info()   // General information
log.Warn()   // Warning messages
log.Error()  // Error messages
```

### Testing

```go
// Table-driven tests
func TestCalculate(t *testing.T) {
    tests := []struct {
        name     string
        input    int
        expected int
    }{
        {"positive", 5, 10},
        {"negative", -5, 0},
        {"zero", 0, 0},
    }

    for _, tt := range tests {
        t.Run(tt.name, func(t *testing.T) {
            result := Calculate(tt.input)
            assert.Equal(t, tt.expected, result)
        })
    }
}
```

## Architecture Guidelines

### Event-Driven Patterns

```go
// Events are immutable
type OpportunityDiscovered struct {
    ID        uuid.UUID
    Timestamp time.Time
    Data      OpportunityData
}

// Commands trigger actions
type StartResearch struct {
    Budget    decimal.Decimal
    Topics    []string
}
```

### Actor Model

```go
// Actors process messages sequentially
type Actor interface {
    Receive(msg Message)
    Start() error
    Stop() error
}
```

## Performance Considerations

- Profile before optimizing
- Use benchmarks for critical paths
- Avoid premature optimization
- Consider memory allocation

## Security

- Never commit secrets
- Validate all inputs
- Use parameterized queries
- Follow OWASP guidelines

## Documentation

### Code Comments

```go
// TrendHunter discovers emerging trends from various data sources.
// It uses AI to analyze patterns and identify opportunities.
type TrendHunter struct {
    // ...
}

// ExtractTrends analyzes the provided data sources and returns
// a list of identified trends sorted by relevance score.
func (h *TrendHunter) ExtractTrends(sources []DataSource) ([]Trend, error) {
    // ...
}
```

### ADR (Architecture Decision Records)

For significant changes, create an ADR:

```markdown
# ADR-XXX: Title

## Status
Accepted/Rejected/Deprecated

## Context
Why we need this decision

## Decision
What we decided

## Consequences
What happens as a result
```

## Getting Help

- Check existing documentation
- Search closed issues
- Ask in discussions
- Contact maintainers

## Recognition

Contributors are recognized in:
- README.md contributors section
- Release notes
- Project credits

## License

By contributing, you agree that your contributions will be licensed under the MIT License.