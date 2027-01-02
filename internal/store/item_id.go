package store

import (
	"time"

	"github.com/kapetan-io/errors"
	"github.com/kapetan-io/tiger/assert"
	"github.com/segmentio/ksuid"
)

func newItemID(now time.Time) ksuid.KSUID {
	id, err := ksuid.NewRandomWithTime(now)
	assert.NoError(err, "generating initial partition item ID")
	return id
}

func seedItemID(current *ksuid.KSUID, largest string) error {
	last, err := ksuid.Parse(largest)
	if err != nil {
		return errors.Errorf("parsing largest item id '%s': %w", largest, err)
	}
	if current.Timestamp() > last.Timestamp() {
		return nil
	}
	seed, err := ksuid.FromParts(last.Time().Add(time.Second), current.Payload())
	if err != nil {
		return err
	}
	if seed.Timestamp() <= last.Timestamp() {
		return errors.New("item ID timestamp exhausted")
	}
	*current = seed
	return nil
}
