package transfer

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestQueuePrefersSmallLaneWhileLargeIsCapped(t *testing.T) {
	var files []remoteFile
	for i := 0; i < 6; i++ {
		files = append(files, remoteFile{rel: "s", size: 1})
	}
	files = append(files, remoteFile{rel: "L1", size: 100, large: true}, remoteFile{rel: "L2", size: 100, large: true})
	q := newWorkQueue(files, 4, 1)

	var mu sync.Mutex
	var got []remoteFile
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			file, ok := q.Pop(ctx)
			if !ok {
				return
			}
			mu.Lock()
			got = append(got, file)
			mu.Unlock()
			if file.large {
				time.Sleep(100 * time.Millisecond)
			}
			q.Done(file.large)
		}()
	}
	wg.Wait()
	large := 0
	for _, file := range got {
		if file.large {
			large++
		}
	}
	if large > 1 {
		t.Fatalf("started %d large files in the first wave; cap is 1", large)
	}
	if len(got) != 4 {
		t.Fatalf("started %d files, want 4", len(got))
	}
}

func TestOrderedQueueStartsInOrderAndHonorsLargeCap(t *testing.T) {
	files := []remoteFile{
		{rel: "L1", size: 100, large: true},
		{rel: "L2", size: 90, large: true},
		{rel: "S1", size: 1},
		{rel: "S2", size: 1},
	}
	q := newOrderedWorkQueue(files, 4, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	first, ok := q.Pop(ctx)
	if !ok || first.rel != "L1" {
		t.Fatalf("first = %+v ok=%v", first, ok)
	}
	second, ok := q.Pop(ctx)
	if !ok || second.rel != "S1" {
		t.Fatalf("second = %+v ok=%v, want S1 while L2 waits on the large cap", second, ok)
	}
	third, ok := q.Pop(ctx)
	if !ok || third.rel != "S2" {
		t.Fatalf("third = %+v ok=%v", third, ok)
	}

	done := make(chan remoteFile, 1)
	go func() {
		file, popped := q.Pop(ctx)
		if popped {
			done <- file
		}
		close(done)
	}()
	select {
	case file := <-done:
		t.Fatalf("started %s before a large slot was free", file.rel)
	case <-time.After(50 * time.Millisecond):
	}

	q.Done(true)
	select {
	case file := <-done:
		if file.rel != "L2" {
			t.Fatalf("after large slot freed, got %s", file.rel)
		}
	case <-ctx.Done():
		t.Fatal("L2 did not start after the large slot was freed")
	}
	q.Done(false)
	q.Done(false)
	q.Done(true)
}
