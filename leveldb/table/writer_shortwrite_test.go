// Copyright (c) 2020 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package table

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"
)

// memSink is an in-memory io.Writer whose Write accepts at most limit bytes
// per call. When limit < len(p), it performs the partial write and returns
// nil, emulating a writer that silently truncates writes.
type memSink struct {
	buf   bytes.Buffer
	limit int
}

func (s *memSink) Write(p []byte) (int, error) {
	n := len(p)
	if n > s.limit {
		n = s.limit
	}
	return s.buf.Write(p[:n])
}

func (s *memSink) Len() int {
	return s.buf.Len()
}

func (s *memSink) Bytes() []byte {
	return s.buf.Bytes()
}

// TestShortWrite makes sure a short-writing sink can never produce a
// successfully closed table.
func TestShortWrite(t *testing.T) {
	o := &opt.Options{BlockSize: 1024, Compression: opt.NoCompression}

	t.Run("fails during data block writes", func(t *testing.T) {
		sink := &memSink{limit: 3}
		tw := NewWriter(sink, o, nil, 0)

		var appendErr error
		for i := 0; i < 256; i++ {
			key := []byte(fmt.Sprintf("key-%03d", i))
			if err := tw.Append(key, bytes.Repeat([]byte{'v'}, 64)); err != nil {
				appendErr = err
				break
			}
		}

		// Either Append already observed the failure or Close must report it;
		// in no case may Close succeed.
		if appendErr != nil && !errors.Is(appendErr, io.ErrShortWrite) {
			t.Fatalf("append: got %v, want io.ErrShortWrite", appendErr)
		}
		if err := tw.Close(); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("close: got %v, want io.ErrShortWrite", err)
		}
		// The failure sticks.
		if err := tw.Append([]byte("more"), []byte("data")); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("append after failure: got %v, want io.ErrShortWrite", err)
		}
		if err := tw.Close(); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("second close: got %v, want io.ErrShortWrite", err)
		}

		// BytesLen must not count the block whose write did not land in full.
		if got := tw.BytesLen(); got > sink.Len() {
			t.Fatalf("bytes written %d exceeds reported BytesLen %d", sink.Len(), got)
		}
		// And the truncated file must not be readable.
		assertTruncatedTableUnreadable(t, sink, o)
	})

	t.Run("fails while closing", func(t *testing.T) {
		// A sink that accepts full writes until the table is being finalized,
		// then starts truncating. All Appends succeed but Close must fail.
		sink := &memSink{limit: 1 << 20}
		tw := NewWriter(sink, o, nil, 0)
		for i := 0; i < 4; i++ {
			key := []byte(fmt.Sprintf("key-%03d", i))
			if err := tw.Append(key, []byte("value")); err != nil {
				t.Fatalf("append #%d: %v", i, err)
			}
		}
		sink.limit = 3
		if err := tw.Close(); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("close: got %v, want io.ErrShortWrite", err)
		}
		assertTruncatedTableUnreadable(t, sink, o)
	})
}

// assertTruncatedTableUnreadable opens the truncated table (the reader is
// lazy, so opening itself may not fail) and asserts that no key can be read.
func assertTruncatedTableUnreadable(t *testing.T, sink *memSink, o *opt.Options) {
	t.Helper()
	r, err := NewReader(bytes.NewReader(sink.Bytes()), int64(sink.Len()), storage.FileDesc{}, nil, nil, o)
	if err != nil {
		return
	}
	iter := r.NewIterator(nil, nil)
	defer iter.Release()
	if iter.Next() {
		t.Fatal("truncated table unexpectedly yielded an entry")
	}
	if err := iter.Error(); err == nil {
		if _, err := r.Get([]byte("key-000"), nil); err == nil {
			t.Fatal("truncated table unexpectedly readable without error")
		}
	}
}

// TestFullWrite_RoundTrip verifies a full-writing sink still produces a table
// that can be reopened and read back.
func TestFullWrite_RoundTrip(t *testing.T) {
	o := &opt.Options{BlockSize: 1024, Compression: opt.NoCompression}
	sink := &memSink{limit: 1 << 20}

	want := map[string]string{}
	tw := NewWriter(sink, o, nil, 0)
	for i := 0; i < 128; i++ {
		key := []byte(fmt.Sprintf("key-%03d", i))
		value := bytes.Repeat([]byte{'v'}, 1+(i%500))
		if err := tw.Append(key, value); err != nil {
			t.Fatalf("append #%d: %v", i, err)
		}
		want[string(key)] = string(value)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := tw.BytesLen(); got != sink.Len() {
		t.Fatalf("BytesLen: got %d, want %d", got, sink.Len())
	}

	r, err := NewReader(bytes.NewReader(sink.Bytes()), int64(sink.Len()), storage.FileDesc{}, nil, nil, o)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	for key, value := range want {
		got, err := r.Get([]byte(key), nil)
		if err != nil {
			t.Fatalf("get %q: %v", key, err)
		}
		if string(got) != value {
			t.Fatalf("get %q: got %d bytes, want %d bytes", key, len(got), len(value))
		}
	}
}
