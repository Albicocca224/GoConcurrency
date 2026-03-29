package main

import (
	"fmt"
	"sync"
)

func solutionSyncMap() {
	var safeMap sync.Map
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(key int) {
			defer wg.Done()
			safeMap.Store("key", key)
		}(i)
	}

	wg.Wait()

	value, ok := safeMap.Load("key")
	if ok {
		fmt.Printf("Value: %v\n", value)
	}
}

func solutionRWMutex() {
	unsafeMap := make(map[string]int)
	var mu sync.RWMutex
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(key int) {
			defer wg.Done()
			mu.Lock()
			unsafeMap["key"] = key
			mu.Unlock()
		}(i)
	}

	wg.Wait()

	mu.RLock()
	value := unsafeMap["key"]
	mu.RUnlock()

	fmt.Printf("Value: %d\n", value)
}

func main() {
	solutionSyncMap()
	solutionRWMutex()
}
