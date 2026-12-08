// Copyright (c) 2020 The LevelDB-Go and Pebble Authors. All rights reserved. Use
// of this source code is governed by a BSD-style license that can be found in
// the LICENSE file.

package journal

import (
	"bytes"
	"errors"
	"io"
	"io/ioutil"
	"testing"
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

// TestShortWrite propagates a short write from the underlying sink through
// Flush, Close, Next and the journal writer, and makes sure the failure sticks.
func TestShortWrite(t *testing.T) {
	sink := &memSink{limit: 3}
	w := NewWriter(sink)

	// First record lands entirely in the in-memory block buffer.
	ww, err := w.Next()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ww.Write(bytes.Repeat([]byte("a"), 100)); err != nil {
		t.Fatal(err)
	}

	// Flushing pushes the chunk through the short-writing sink.
	if err := w.Flush(); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("flush: got %v, want io.ErrShortWrite", err)
	}

	// The failure must stick.
	if _, err := w.Next(); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("next after failure: got %v, want io.ErrShortWrite", err)
	}
	if err := w.Flush(); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("flush after failure: got %v, want io.ErrShortWrite", err)
	}
	if err := w.Close(); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("close: got %v, want io.ErrShortWrite", err)
	}

	// Only the bytes that actually reached the sink may be reported as size.
	if got, want := w.Size(), int64(sink.Len()); got != want {
		t.Fatalf("size: got %d, want %d (only landed bytes)", got, want)
	}
}

// TestShortWrite_BlockBoundary triggers the failure while writing a full
// 32KiB block rather than during an explicit Flush.
func TestShortWrite_BlockBoundary(t *testing.T) {
	sink := &memSink{limit: 3}
	w := NewWriter(sink)

	ww, err := w.Next()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ww.Write(bytes.Repeat([]byte("b"), blockSize)); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("write: got %v, want io.ErrShortWrite", err)
	}
	if err := w.Close(); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("close: got %v, want io.ErrShortWrite", err)
	}
	if got, want := w.Size(), int64(sink.Len()); got != want {
		t.Fatalf("size: got %d, want %d (only landed bytes)", got, want)
	}
}

// TestShortWrite_Reset ensures Reset surfaces the pending write error and
// restores the writer to a usable state with a healthy sink.
func TestShortWrite_Reset(t *testing.T) {
	sink := &memSink{limit: 3}
	w := NewWriter(sink)

	ww, err := w.Next()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ww.Write(bytes.Repeat([]byte("c"), 100)); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("flush: got %v, want io.ErrShortWrite", err)
	}

	full := new(bytes.Buffer)
	if err := w.Reset(full); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("reset: got %v, want io.ErrShortWrite", err)
	}

	// The reset writer must work again against the full-writing sink.
	ww, err = w.Next()
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("d"), 2*blockSize)
	if _, err := ww.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r := NewReader(full, dropper{t}, true, true)
	rr, err := r.Next()
	if err != nil {
		t.Fatal(err)
	}
	got, err := ioutil.ReadAll(rr)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("reopened record length: got %d, want %d", len(got), len(payload))
	}
}

// TestFullWrite_RoundTrip verifies that a sink accepting full writes still
// produces a journal that can be reopened and read back unchanged.
func TestFullWrite_RoundTrip(t *testing.T) {
	records := [][]byte{
		bytes.Repeat([]byte("a"), 1000),
		bytes.Repeat([]byte("b"), blockSize+1024),
		[]byte(""),
		bytes.Repeat([]byte("c"), 8000),
	}

	sink := &memSink{limit: 1 << 20} // effectively accepts any write in full
	w := NewWriter(sink)
	for _, rec := range records {
		ww, err := w.Next()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ww.Write(rec); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got, want := w.Size(), int64(sink.Len()); got != want {
		t.Fatalf("size: got %d, want %d", got, want)
	}

	r := NewReader(bytes.NewReader(sink.Bytes()), dropper{t}, true, true)
	for i, want := range records {
		rr, err := r.Next()
		if err != nil {
			t.Fatalf("record #%d: %v", i, err)
		}
		got, err := ioutil.ReadAll(rr)
		if err != nil {
			t.Fatalf("record #%d read: %v", i, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("record #%d: got %d bytes, want %d bytes", i, len(got), len(want))
		}
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("final next: got %v, want io.EOF", err)
	}
}
