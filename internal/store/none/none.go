package none

import (
	"context"

	"github.com/samuel-fonseca/driftwatch/internal/quote"
)

type Store struct{}

func Open() (*Store, error) {
	return &Store{}, nil
}

func (s *Store) WriteBatch(ctx context.Context, batch []quote.Quote) error { return nil }
func (s *Store) Close() error                                              { return nil }
