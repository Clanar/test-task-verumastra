package main

import (
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type Order struct {
	ID     int
	UserID int
	Amount int
}

type ProcessorOption func(*OrderProcessor)

func WithProcessingHook(hook func(order Order, start, end time.Time)) ProcessorOption {
	return func(op *OrderProcessor) {
		op.onProcessed = hook
	}
}

type task struct {
	userID int
	order  Order
}

type OrderProcessor struct {
	orderChan   chan Order
	taskChan    chan task
	doneChan    chan int
	numWorkers  int
	balances    sync.Map
	shutdown    bool
	shutdownMu  sync.RWMutex
	wg          sync.WaitGroup
	onProcessed func(order Order, start, end time.Time)
}

func NewOrderProcessor(numWorkers int, opts ...ProcessorOption) *OrderProcessor {
	if numWorkers < 1 {
		numWorkers = 1
	}

	op := &OrderProcessor{
		orderChan:  make(chan Order, numWorkers*100),
		taskChan:   make(chan task, numWorkers),
		doneChan:   make(chan int, numWorkers),
		numWorkers: numWorkers,
	}

	for _, opt := range opts {
		opt(op)
	}

	op.wg.Add(1)
	go op.dispatcher()

	for i := 0; i < numWorkers; i++ {
		op.wg.Add(1)
		go op.worker()
	}

	return op
}

func (op *OrderProcessor) worker() {
	defer op.wg.Done()

	hook := op.onProcessed

	for t := range op.taskChan {
		start := time.Now()

		sleepDuration := time.Duration(50+rand.Intn(151)) * time.Millisecond
		time.Sleep(sleepDuration)

		balPtr, _ := op.balances.LoadOrStore(t.userID, new(int64))
		atomic.AddInt64(balPtr.(*int64), int64(t.order.Amount))

		end := time.Now()

		if hook != nil {
			hook(t.order, start, end)
		}

		op.doneChan <- t.userID
	}
}

// Dispatcher manages per-user queues and dispatches work to workers.
// It ensures only one order per user is in-flight at any time.
// Per-user queue state is cleaned up when a user's queue drains.
func (op *OrderProcessor) dispatcher() {
	defer op.wg.Done()

	userQueues := make(map[int][]Order)
	inFlight := make(map[int]bool)

	tryDispatch := func(userID int) bool {
		if len(userQueues[userID]) == 0 || inFlight[userID] {
			return false
		}
		order := userQueues[userID][0]
		select {
		case op.taskChan <- task{userID: userID, order: order}:
			userQueues[userID] = userQueues[userID][1:]
			if len(userQueues[userID]) == 0 {
				delete(userQueues, userID)
			}
			inFlight[userID] = true
			return true
		default:
			return false
		}
	}

	dispatchPending := func() {
		for userID := range userQueues {
			if !inFlight[userID] {
				tryDispatch(userID)
			}
		}
	}

	for {
		select {
		case order, ok := <-op.orderChan:
			if !ok {
				goto drainPhase
			}
			userQueues[order.UserID] = append(userQueues[order.UserID], order)
			tryDispatch(order.UserID)

		case userID := <-op.doneChan:
			delete(inFlight, userID)

			tryDispatch(userID)

			dispatchPending()
		}
	}

drainPhase:
	for len(userQueues) > 0 || len(inFlight) > 0 {

		dispatchPending()

		if len(inFlight) == 0 && len(userQueues) > 0 {
			for userID := range userQueues {
				if len(userQueues[userID]) > 0 && !inFlight[userID] {
					order := userQueues[userID][0]
					op.taskChan <- task{userID: userID, order: order}
					userQueues[userID] = userQueues[userID][1:]
					if len(userQueues[userID]) == 0 {
						delete(userQueues, userID)
					}
					inFlight[userID] = true
					break
				}
			}
		}

		if len(inFlight) == 0 {
			break
		}

		userID := <-op.doneChan
		delete(inFlight, userID)
		tryDispatch(userID)
	}

	close(op.taskChan)
}

func (op *OrderProcessor) Submit(order Order) error {
	op.shutdownMu.RLock()
	defer op.shutdownMu.RUnlock()

	if op.shutdown {
		return errors.New("processor has been shut down")
	}

	op.orderChan <- order
	return nil
}

func (op *OrderProcessor) Shutdown() {
	op.shutdownMu.Lock()
	if op.shutdown {
		op.shutdownMu.Unlock()
		return
	}
	op.shutdown = true
	close(op.orderChan)
	op.shutdownMu.Unlock()

	op.wg.Wait()
}

func (op *OrderProcessor) GetBalance(userID int) int {
	balPtr, ok := op.balances.Load(userID)
	if !ok {
		return 0
	}
	return int(atomic.LoadInt64(balPtr.(*int64)))
}
