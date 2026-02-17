package main

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBasicProcessing(t *testing.T) {
	op := NewOrderProcessor(2)

	orders := []Order{
		{ID: 1, UserID: 1, Amount: 100},
		{ID: 2, UserID: 1, Amount: 200},
		{ID: 3, UserID: 1, Amount: 50},
	}

	for _, order := range orders {
		if err := op.Submit(order); err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	op.Shutdown()

	expected := 350
	got := op.GetBalance(1)
	if got != expected {
		t.Errorf("GetBalance(1) = %d, want %d", got, expected)
	}
}

func TestConcurrentUsers(t *testing.T) {
	op := NewOrderProcessor(4)

	var wg sync.WaitGroup
	numUsers := 10
	ordersPerUser := 5
	amountPerOrder := 100

	for userID := 1; userID <= numUsers; userID++ {
		wg.Add(1)
		go func(uid int) {
			defer wg.Done()
			for i := 0; i < ordersPerUser; i++ {
				order := Order{
					ID:     uid*1000 + i,
					UserID: uid,
					Amount: amountPerOrder,
				}
				if err := op.Submit(order); err != nil {
					t.Errorf("Submit failed for user %d: %v", uid, err)
				}
			}
		}(userID)
	}

	wg.Wait()
	op.Shutdown()

	expectedBalance := ordersPerUser * amountPerOrder
	for userID := 1; userID <= numUsers; userID++ {
		got := op.GetBalance(userID)
		if got != expectedBalance {
			t.Errorf("GetBalance(%d) = %d, want %d", userID, got, expectedBalance)
		}
	}
}

type interval struct {
	start, end time.Time
}

func overlaps(a, b interval) bool {
	return a.start.Before(b.end) && b.start.Before(a.end)
}

// TestSameUserSerialization submits multiple orders for the same UserID,
// records the wall-clock start/end of each processing step,
// and asserts that no two executions for that user overlapped in time
func TestSameUserSerialization(t *testing.T) {
	var mu sync.Mutex
	var intervals []interval

	op := NewOrderProcessor(4, WithProcessingHook(func(order Order, start, end time.Time) {
		if order.UserID == 1 {
			mu.Lock()
			intervals = append(intervals, interval{start, end})
			mu.Unlock()
		}
	}))

	numOrders := 5
	for i := 0; i < numOrders; i++ {
		if err := op.Submit(Order{ID: i, UserID: 1, Amount: 10}); err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	op.Shutdown()

	if len(intervals) != numOrders {
		t.Fatalf("Expected %d intervals, got %d", numOrders, len(intervals))
	}

	for i := 0; i < len(intervals); i++ {
		for j := i + 1; j < len(intervals); j++ {
			if overlaps(intervals[i], intervals[j]) {
				t.Errorf("Intervals overlap: [%v-%v] and [%v-%v]",
					intervals[i].start, intervals[i].end,
					intervals[j].start, intervals[j].end)
			}
		}
	}
}

// TestDifferentUsersParallel submits orders for at least 2 different users,
// measures total wall time, and asserts it is less than the sum of
// individual processing times
func TestDifferentUsersParallel(t *testing.T) {
	var mu sync.Mutex
	var totalProcessingTime time.Duration

	op := NewOrderProcessor(4, WithProcessingHook(func(order Order, start, end time.Time) {
		duration := end.Sub(start)
		mu.Lock()
		totalProcessingTime += duration
		mu.Unlock()
	}))

	start := time.Now()

	for userID := 1; userID <= 4; userID++ {
		if err := op.Submit(Order{ID: userID, UserID: userID, Amount: 100}); err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	op.Shutdown()
	wallTime := time.Since(start)

	// If processed in parallel, wall time should be significantly less than
	// sum of individual processing times
	threshold := totalProcessingTime * 75 / 100
	if wallTime >= threshold {
		t.Errorf("Wall time %v >= %v (75%% of total processing time %v), suggests insufficient parallelism",
			wallTime, threshold, totalProcessingTime)
	}
}

// TestSkewedDistribution tests that orders for different users are processed
// in parallel even when one user has many more orders than others
func TestSkewedDistribution(t *testing.T) {
	var mu sync.Mutex
	userProcessingTime := make(map[int]time.Duration)

	op := NewOrderProcessor(4, WithProcessingHook(func(order Order, start, end time.Time) {
		duration := end.Sub(start)
		mu.Lock()
		userProcessingTime[order.UserID] += duration
		mu.Unlock()
	}))

	start := time.Now()

	// Submit 10 orders for user 1
	for i := 0; i < 10; i++ {
		if err := op.Submit(Order{ID: i, UserID: 1, Amount: 10}); err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	// Submit 1 order each for users 2, 3, 4
	for userID := 2; userID <= 4; userID++ {
		if err := op.Submit(Order{ID: 100 + userID, UserID: userID, Amount: 10}); err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	op.Shutdown()
	wallTime := time.Since(start)

	mu.Lock()
	user1Time := userProcessingTime[1]
	user2Time := userProcessingTime[2]
	user3Time := userProcessingTime[3]
	user4Time := userProcessingTime[4]
	mu.Unlock()

	totalOtherUsers := user2Time + user3Time + user4Time

	if wallTime >= user1Time+totalOtherUsers {
		t.Errorf("No parallelism detected: wall=%v, user1=%v, others=%v",
			wallTime, user1Time, totalOtherUsers)
	}

	maxExpectedWall := user1Time * 150 / 100
	if wallTime > maxExpectedWall {
		t.Errorf("Wall time %v much greater than user1 time %v, suggests blocking",
			wallTime, user1Time)
	}
}

// TestSubmitAfterShutdown calls Shutdown, then calls Submit,
// and asserts a non-nil error is returned.
func TestSubmitAfterShutdown(t *testing.T) {
	op := NewOrderProcessor(2)
	op.Shutdown()

	err := op.Submit(Order{ID: 1, UserID: 1, Amount: 100})
	if err == nil {
		t.Error("Submit after Shutdown should return error, got nil")
	}
}

func TestNoGoroutineLeaks(t *testing.T) {
	runtime.GC()
	time.Sleep(100 * time.Millisecond)

	baseline := runtime.NumGoroutine()

	op := NewOrderProcessor(10)

	for i := 0; i < 20; i++ {
		if err := op.Submit(Order{ID: i, UserID: i % 5, Amount: 10}); err != nil {
			t.Fatalf("Submit failed: %v", err)
		}
	}

	op.Shutdown()

	time.Sleep(100 * time.Millisecond)
	runtime.GC()

	after := runtime.NumGoroutine()

	tolerance := 2
	if after > baseline+tolerance {
		t.Errorf("Goroutine leak: before=%d, after=%d (tolerance=%d)", baseline, after, tolerance)
	}
}

func TestRaceCondition(t *testing.T) {
	op := NewOrderProcessor(8)

	var wg sync.WaitGroup
	var submitted int64

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				err := op.Submit(Order{
					ID:     id*1000 + j,
					UserID: j % 5,
					Amount: 1,
				})
				if err == nil {
					atomic.AddInt64(&submitted, 1)
				}
			}
		}(i)
	}

	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(userID int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = op.GetBalance(userID)
				time.Sleep(time.Millisecond)
			}
		}(i)
	}

	wg.Wait()
	op.Shutdown()

	expectedPerUser := 10 * 10 * 1
	for userID := 0; userID < 5; userID++ {
		got := op.GetBalance(userID)
		if got != expectedPerUser {
			t.Errorf("GetBalance(%d) = %d, want %d", userID, got, expectedPerUser)
		}
	}
}

func TestManyUsers(t *testing.T) {
	op := NewOrderProcessor(4)

	numUsers := 100
	ordersPerUser := 3

	var wg sync.WaitGroup
	for userID := 1; userID <= numUsers; userID++ {
		wg.Add(1)
		go func(uid int) {
			defer wg.Done()
			for i := 0; i < ordersPerUser; i++ {
				op.Submit(Order{ID: uid*1000 + i, UserID: uid, Amount: uid})
			}
		}(userID)
	}

	wg.Wait()
	op.Shutdown()

	for userID := 1; userID <= numUsers; userID++ {
		expected := userID * ordersPerUser
		got := op.GetBalance(userID)
		if got != expected {
			t.Errorf("GetBalance(%d) = %d, want %d", userID, got, expected)
		}
	}
}
