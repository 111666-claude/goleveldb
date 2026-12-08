// Copyright (c) 2012, Suryandaru Triandana <syndtr@gmail.com>
// All rights reserved.
//
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

package leveldb

import (
	"io"
	"os"

	"github.com/syndtr/goleveldb/leveldb/errors"
	"github.com/syndtr/goleveldb/leveldb/journal"
	"github.com/syndtr/goleveldb/leveldb/storage"
)

// ErrCheckpointExist is returned when the checkpoint target already exists
// or is not empty.
var ErrCheckpointExist = errors.New("leveldb: checkpoint target already exists")

// copyCheckpointFile copies a single file with the given file descriptor
// from the source storage to the target storage.
func copyCheckpointFile(src *iStorage, dst storage.Storage, fd storage.FileDesc) (err error) {
	r, err := src.Open(fd)
	if err != nil {
		return err
	}
	defer r.Close()

	w, err := dst.Create(fd)
	if err != nil {
		return err
	}
	if _, err = io.Copy(w, r); err == nil {
		err = w.Sync()
	}
	if cerr := w.Close(); err == nil {
		err = cerr
	}
	return err
}

// Checkpoint creates a consistent checkpoint of the DB into the given
// storage. The checkpoint reflects the complete key/value state of a single
// committed sequence, including overwrites and deletions; it will never
// contain a partially applied batch. The target storage must be empty,
// otherwise ErrCheckpointExist will be returned.
//
// The checkpoint is created without interrupting concurrent reads, writes
// and compactions on the source DB, except for a brief memtable rotation.
// The source DB remains fully usable during and after the checkpoint.
//
// The checkpoint is only made visible (by pointing the target CURRENT file
// at the generated manifest) after every table file and the manifest have
// been fully written and synced. If an error occurs midway, all files
// written so far are removed, so the target cannot be mistaken for a
// complete checkpoint.
//
// The target storage is NOT closed by this method; the caller retains
// ownership of it.
func (db *DB) Checkpoint(stor storage.Storage) (err error) {
	if err := db.ok(); err != nil {
		return err
	}
	if stor == nil {
		return os.ErrInvalid
	}

	// Lock the target storage, so that no two checkpoints (or DB instances)
	// can use it at the same time.
	lock, err := stor.Lock()
	if err != nil {
		return err
	}
	defer lock.Unlock()

	// The target storage must be empty.
	if _, err := stor.GetMeta(); err == nil {
		return ErrCheckpointExist
	}
	if fds, lerr := stor.List(storage.TypeAll); lerr != nil {
		return lerr
	} else if len(fds) > 0 {
		return ErrCheckpointExist
	}

	// Keep track of created files; on failure remove them all so that the
	// target cannot be mistaken for a complete checkpoint.
	var created []storage.FileDesc
	defer func() {
		if err != nil {
			for _, fd := range created {
				if rerr := stor.Remove(fd); rerr != nil {
					db.logf("checkpoint@cleanup removing %s %q", fd, rerr)
				}
			}
		}
	}()

	// Acquire the write lock and rotate the memtable, waiting until the
	// frozen memtable has been compacted into tables. After this point all
	// committed data resides in table files referenced by the current
	// version. The write lock is only held for the rotation, not for the
	// (potentially long) file copy below.
	select {
	case db.writeLockC <- struct{}{}:
	case perr := <-db.compPerErrC:
		return perr
	case <-db.closeC:
		return ErrClosed
	}
	if _, err = db.rotateMem(0, true); err != nil {
		<-db.writeLockC
		return err
	}
	// Reference the current version; this prevents concurrent compactions
	// from deleting its table files while they are being copied. Capture
	// the sequence and next file number atomically with the version, so
	// that the checkpoint describes exactly this committed state.
	v := db.s.version()
	seq := db.getSeq()
	nextFileNum := db.s.nextFileNum()
	<-db.writeLockC
	defer v.release()

	// Copy the table files.
	for _, tables := range v.levels {
		for _, t := range tables {
			if err = copyCheckpointFile(db.s.stor, stor, t.fd); err != nil {
				return err
			}
			created = append(created, t.fd)
		}
	}

	// Generate a manifest describing exactly the referenced version.
	var (
		mfd = storage.FileDesc{Type: storage.TypeManifest, Num: nextFileNum}
		rec = &sessionRecord{}
	)
	rec.setComparer(db.s.icmp.uName())
	rec.setNextFileNum(nextFileNum + 1)
	rec.setJournalNum(nextFileNum + 1)
	rec.setSeqNum(seq)
	v.fillRecord(rec)

	mw, err := stor.Create(mfd)
	if err != nil {
		return err
	}
	created = append(created, mfd)
	jw := journal.NewWriter(mw)
	w, err := jw.Next()
	if err == nil {
		err = rec.encode(w)
	}
	if err == nil {
		err = jw.Flush()
	}
	if err == nil {
		err = mw.Sync()
	}
	if cerr := mw.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}

	// Finally, point CURRENT at the new manifest. This is the commit point
	// of the checkpoint: only after this does the target become a valid,
	// openable DB.
	return stor.SetMeta(mfd)
}

// CheckpointFile creates a consistent checkpoint of the DB into a new
// directory at the given path. The directory must not already exist,
// otherwise ErrCheckpointExist will be returned. See Checkpoint for
// details.
//
// If the checkpoint fails, the created directory is removed.
func (db *DB) CheckpointFile(path string) (err error) {
	if err := db.ok(); err != nil {
		return err
	}
	// The target directory must not exist.
	if _, err := os.Stat(path); err == nil {
		return ErrCheckpointExist
	} else if !os.IsNotExist(err) {
		return err
	}

	stor, err := storage.OpenFile(path, false)
	if err != nil {
		return err
	}

	if err := db.Checkpoint(stor); err != nil {
		stor.Close()
		// The directory was created by us and the checkpoint failed; remove
		// it so that no half-written checkpoint is left behind.
		os.RemoveAll(path)
		return err
	}
	return stor.Close()
}
