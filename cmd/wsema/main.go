package main

import (
	"context"
	"fmt"
	"os"

	"github.com/Bz-Lxt/wsema"
)

func main() {
	s, err := wsema.New(3)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := s.Acquire(context.Background(), 2); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(s.Available())
	if err := s.Release(2); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(s.Available())
}
