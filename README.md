Run all tests with the race detector and verbose output:

```bash
go test -race -count=1 -v 
```

Run a specific test:

```bash
go test -race -run TestSkewedDistribution -v 
```

## Test Descriptions

| Test | Description |
|------|-------------|
| `TestBasicProcessing` | Submits orders for one user and verifies correct balance |
| `TestConcurrentUsers` | Concurrent submissions for multiple users from multiple goroutines |
| `TestSameUserSerialization` | Verifies orders for the same user never overlap in time |
| `TestDifferentUsersParallel` | Proves parallelism by measuring wall time vs total processing time |
| `TestSkewedDistribution` | Verifies parallelism under skewed load (many orders for one user, few for others) |
| `TestSubmitAfterShutdown` | Confirms Submit returns error after Shutdown |
| `TestNoGoroutineLeaks` | Verifies all goroutines exit after Shutdown |
| `TestRaceCondition` | Stress test with concurrent Submit and GetBalance calls |
| `TestManyUsers` | Verifies correct handling of 100+ concurrent users |
