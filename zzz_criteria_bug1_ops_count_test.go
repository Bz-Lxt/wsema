package wsema_test

import (
	"context"
	"sync"
	"testing"

	"github.com/Bz-Lxt/wsema"
)

func TestOpsMatchesSuccessfulReleases(t *testing.T) {
	const n = 200
	s, err := wsema.New(n)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := s.Acquire(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := s.Release(1); err != nil {
				errs <- err
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("Release: %v", err)
	}
	if s.Available() != n {
		t.Fatalf("Available=%d want %d", s.Available(), n)
	}
	if s.Ops() != n {
		t.Fatalf("Ops=%d want %d", s.Ops(), n)
	}
}
