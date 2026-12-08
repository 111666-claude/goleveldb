// Copyright (c) 2012, Suryandaru Triandana <syndtr@gmail.com>
// All rights reserved.
//
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

package leveldb

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/onsi/gomega"

	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"
	"github.com/syndtr/goleveldb/leveldb/testutil"
	"github.com/syndtr/goleveldb/leveldb/util"
)

func checkpointOldKey(i int) []byte {
	return []byte(fmt.Sprintf("old%03d", i))
}

// TestDB_Checkpoint runs 100 atomic batches that synchronously bump the
// sequence numbers of keys 'a' and 'b' and delete the previous old key,
// while a checkpoint is taken concurrently with the writes and manual
// compactions. The checkpoint, once reopened with OpenFile, must reflect a
// single committed sequence: 'a' and 'b' must be identical and the old keys
// deleted up to that sequence must be gone.
func TestDB_Checkpoint(t *testing.T) {
	srcPath := filepath.Join(os.TempDir(), fmt.Sprintf("goleveldb-checkpoint-src-%d", os.Getpid()))
	dstPath := filepath.Join(os.TempDir(), fmt.Sprintf("goleveldb-checkpoint-dst-%d", os.Getpid()))
	defer os.RemoveAll(srcPath)
	defer os.RemoveAll(dstPath)

	db, err := OpenFile(srcPath, &opt.Options{WriteBuffer: 32 * 1024})
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}

	const n = 100

	// Preload the counters and the old keys.
	preload := &Batch{}
	preload.Put([]byte("a"), []byte("0"))
	preload.Put([]byte("b"), []byte("0"))
	for i := 0; i < n; i++ {
		preload.Put(checkpointOldKey(i), []byte("old"))
	}
	if err := db.Write(preload, nil); err != nil {
		t.Fatalf("preload: %v", err)
	}

	var wg sync.WaitGroup

	// Writer: 100 atomic batches, each bumps 'a' and 'b' to the same
	// sequence number and deletes the previous old key.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= n; i++ {
			batch := &Batch{}
			batch.Put([]byte("a"), []byte(strconv.Itoa(i)))
			batch.Put([]byte("b"), []byte(strconv.Itoa(i)))
			batch.Delete(checkpointOldKey(i - 1))
			if err := db.Write(batch, nil); err != nil {
				t.Errorf("write batch %d: %v", i, err)
				return
			}
			time.Sleep(200 * time.Microsecond)
		}
	}()

	// Compactor: interleave compactions with the writes and the checkpoint.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 5; i++ {
			time.Sleep(time.Millisecond)
			if err := db.CompactRange(util.Range{}); err != nil {
				return
			}
		}
	}()

	// Take the checkpoint in the middle of the write stream.
	time.Sleep(5 * time.Millisecond)
	if err := db.CheckpointFile(dstPath); err != nil {
		t.Fatalf("CheckpointFile: %v", err)
	}

	wg.Wait()

	// The source DB must still be fully usable.
	if err := db.Put([]byte("post-checkpoint"), []byte("1"), nil); err != nil {
		t.Fatalf("source put after checkpoint: %v", err)
	}
	if _, err := db.Get([]byte("a"), nil); err != nil {
		t.Fatalf("source get after checkpoint: %v", err)
	}
	snap, err := db.GetSnapshot()
	if err != nil {
		t.Fatalf("source snapshot after checkpoint: %v", err)
	}
	snap.Release()
	if err := db.Close(); err != nil {
		t.Fatalf("source close: %v", err)
	}

	// Reopen the checkpoint as an independent DB.
	tdb, err := OpenFile(dstPath, nil)
	if err != nil {
		t.Fatalf("reopen checkpoint: %v", err)
	}
	defer tdb.Close()

	av, err := tdb.Get([]byte("a"), nil)
	if err != nil {
		t.Fatalf("checkpoint get 'a': %v", err)
	}
	bv, err := tdb.Get([]byte("b"), nil)
	if err != nil {
		t.Fatalf("checkpoint get 'b': %v", err)
	}
	if string(av) != string(bv) {
		t.Fatalf("checkpoint has mixed batch state: a=%q b=%q", av, bv)
	}
	k, err := strconv.Atoi(string(av))
	if err != nil || k < 0 || k > n {
		t.Fatalf("invalid counter value %q (err=%v)", av, err)
	}
	t.Logf("checkpoint captured sequence with a=b=%d", k)

	// Old keys deleted up to the captured sequence must be gone, the rest
	// must still be there.
	for i := 0; i < n; i++ {
		_, err := tdb.Get(checkpointOldKey(i), nil)
		if i < k {
			if err != ErrNotFound {
				t.Fatalf("old key %d should be deleted, got err=%v", i, err)
			}
		} else if err != nil {
			t.Fatalf("old key %d should exist, got err=%v", i, err)
		}
	}

	// Writes that happened after the checkpoint must not leak into it.
	if _, err := tdb.Get([]byte("post-checkpoint"), nil); err != ErrNotFound {
		t.Fatalf("post-checkpoint write leaked into checkpoint, err=%v", err)
	}
}

// TestDB_CheckpointErrors verifies the error cases: closed source DB,
// existing target and invalid target path.
func TestDB_CheckpointErrors(t *testing.T) {
	srcPath := filepath.Join(os.TempDir(), fmt.Sprintf("goleveldb-checkpoint-err-src-%d", os.Getpid()))
	defer os.RemoveAll(srcPath)

	db, err := OpenFile(srcPath, nil)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if err := db.Put([]byte("k"), []byte("v"), nil); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Existing target directory.
	existPath := filepath.Join(os.TempDir(), fmt.Sprintf("goleveldb-checkpoint-err-exist-%d", os.Getpid()))
	if err := os.MkdirAll(existPath, 0755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	defer os.RemoveAll(existPath)
	if err := db.CheckpointFile(existPath); err != ErrCheckpointExist {
		t.Fatalf("expected ErrCheckpointExist, got %v", err)
	}

	// Invalid target path: parent component is a regular file.
	filePath := filepath.Join(os.TempDir(), fmt.Sprintf("goleveldb-checkpoint-err-file-%d", os.Getpid()))
	f, err := os.Create(filePath)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	f.Close()
	defer os.Remove(filePath)
	if err := db.CheckpointFile(filepath.Join(filePath, "sub")); err == nil {
		t.Fatal("expected error for invalid path, got nil")
	}

	// Non-empty target storage.
	stor := storage.NewMemStorage()
	defer stor.Close()
	mdb, err := Open(stor, nil)
	if err != nil {
		t.Fatalf("Open mem storage: %v", err)
	}
	if err := mdb.Close(); err != nil {
		t.Fatalf("close mem storage DB: %v", err)
	}
	if err := db.Checkpoint(stor); err != ErrCheckpointExist {
		t.Fatalf("expected ErrCheckpointExist for non-empty storage, got %v", err)
	}

	// Closed source DB.
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closedPath := filepath.Join(os.TempDir(), fmt.Sprintf("goleveldb-checkpoint-err-closed-%d", os.Getpid()))
	defer os.RemoveAll(closedPath)
	if err := db.CheckpointFile(closedPath); err != ErrClosed {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
	if err := db.Checkpoint(storage.NewMemStorage()); err != ErrClosed {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

// TestDB_CheckpointTargetWriteError injects a write failure into the target
// storage midway through the checkpoint. The checkpoint must fail, the
// target must not be left behind as something that looks like a complete
// checkpoint, and the source DB must remain usable.
func TestDB_CheckpointTargetWriteError(t *testing.T) {
	gomega.RegisterTestingT(t)

	src := testutil.NewStorage()
	defer src.Close()

	db, err := Open(src, &opt.Options{WriteBuffer: 32 * 1024})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Populate and compact so that there are table files to copy.
	for i := 0; i < 500; i++ {
		if err := db.Put(tkey(i), tval(i, 200), nil); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	if err := db.CompactRange(util.Range{}); err != nil {
		t.Fatalf("CompactRange: %v", err)
	}

	dst := testutil.NewStorage()
	defer dst.Close()

	// Fail every table write in the target.
	emulErr := fmt.Errorf("emulated target write error")
	dst.EmulateError(testutil.ModeWrite, storage.TypeTable, emulErr)
	err = db.Checkpoint(dst)
	if err == nil {
		t.Fatal("expected checkpoint to fail, got nil error")
	}
	dst.EmulateError(testutil.ModeWrite, storage.TypeTable, nil)

	// The target must not be openable as a complete checkpoint.
	if _, err := Open(dst, &opt.Options{ErrorIfMissing: true}); err == nil {
		t.Fatal("failed checkpoint target must not be openable")
	}

	// The source DB must still be usable.
	if err := db.Put([]byte("after-failure"), []byte("1"), nil); err != nil {
		t.Fatalf("source put after failed checkpoint: %v", err)
	}
	v, err := db.Get([]byte("after-failure"), nil)
	if err != nil || string(v) != "1" {
		t.Fatalf("source get after failed checkpoint: v=%q err=%v", v, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("source close: %v", err)
	}

	// With the emulated error cleared, a fresh checkpoint into an empty
	// storage must succeed and produce a fully openable copy.
	dst2 := testutil.NewStorage()
	defer dst2.Close()
	db2, err := Open(src, nil)
	if err != nil {
		t.Fatalf("reopen source: %v", err)
	}
	if err := db2.Checkpoint(dst2); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("source close: %v", err)
	}
	tdb, err := Open(dst2, nil)
	if err != nil {
		t.Fatalf("open checkpoint: %v", err)
	}
	for _, i := range []int{0, 250, 499} {
		if v, err := tdb.Get(tkey(i), nil); err != nil || string(v) != string(tval(i, 200)) {
			t.Fatalf("checkpoint get %d: err=%v", i, err)
		}
	}
	if _, err := tdb.Get([]byte("after-failure"), nil); err != nil {
		t.Fatalf("checkpoint missing post-failure write: %v", err)
	}
	tdb.Close()
}
