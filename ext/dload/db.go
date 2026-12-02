// Package dload implements functionality to download resources into AIS cluster from external source.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package dload

import (
	"errors"
	"path"
	"sync"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/kvdb"
	"github.com/NVIDIA/aistore/cmn/nlog"
)

const (
	downloaderErrors     = "errors"
	downloaderTasks      = "tasks"
	downloaderCollection = "downloads"

	// Number of errors stored in memory. When the number of errors exceeds
	// this number, then all errors will be flushed to disk
	errCacheSize = 100

	// Number of tasks stored in memory. When the number of tasks exceeds
	// this number, then all errors will be flushed to disk
	taskInfoCacheSize = 1000
)

var errJobNotFound = errors.New("job not found")

type downloaderDB struct {
	mtx    sync.RWMutex
	driver kvdb.Driver

	errCache      map[string][]TaskErrInfo // memory cache for errors, see: errCacheSize
	taskInfoCache map[string][]TaskDlInfo  // memory cache for tasks, see: taskInfoCacheSize
}

func newDownloadDB(driver kvdb.Driver) *downloaderDB {
	return &downloaderDB{
		driver:        driver,
		errCache:      make(map[string][]TaskErrInfo, 10),
		taskInfoCache: make(map[string][]TaskDlInfo, 10),
	}
}

func (db *downloaderDB) errors(id string) (errs []TaskErrInfo, _ error) {
	key := path.Join(downloaderErrors, id)
	if code, err := db.driver.Get(downloaderCollection, key, &errs); err != nil {
		if !cos.IsNotExist(err) {
			nlog.Errorln(err, code)
			return nil, err
		}
		// nothing in DB - return an empty list
		return db.errCache[id], nil
	}

	errs = append(errs, db.errCache[id]...)
	return errs, nil
}

func (db *downloaderDB) getErrors(id string) ([]TaskErrInfo, error) {
	db.mtx.RLock()
	defer db.mtx.RUnlock()
	return db.errors(id)
}

func (db *downloaderDB) persistError(id, objName, errMsg string) {
	db.mtx.Lock()
	defer db.mtx.Unlock()

	errInfo := TaskErrInfo{Name: objName, Err: errMsg}
	if len(db.errCache[id]) < errCacheSize { // if possible store error in cache
		db.errCache[id] = append(db.errCache[id], errInfo)
		return
	}

	errMsgs, err := db.errors(id) // it will also append errors from cache
	if err != nil {
		nlog.Errorln(err)
		return
	}
	errMsgs = append(errMsgs, errInfo)

	key := path.Join(downloaderErrors, id)
	if code, err := db.driver.Set(downloaderCollection, key, errMsgs); err != nil {
		nlog.Errorln(err, code)
		return
	}

	db.errCache[id] = db.errCache[id][:0] // clear cache
}

func (db *downloaderDB) tasks(id string) (tasks []TaskDlInfo, err error) {
	key := path.Join(downloaderTasks, id)
	if code, err := db.driver.Get(downloaderCollection, key, &tasks); err != nil {
		if !cos.IsNotExist(err) {
			nlog.Errorln(err, code)
			return nil, err
		}
		// nothing in DB - return an empty list
		return db.taskInfoCache[id], nil
	}
	tasks = append(tasks, db.taskInfoCache[id]...)
	return
}

func (db *downloaderDB) persistTaskInfo(singleTask *singleTask) error {
	id := singleTask.jobID()

	db.mtx.Lock()
	defer db.mtx.Unlock()

	if len(db.taskInfoCache[id]) < taskInfoCacheSize { // if possible store task in cache
		db.taskInfoCache[id] = append(db.taskInfoCache[id], singleTask.ToTaskDlInfo())
		return nil
	}

	persistedTasks, err := db.tasks(id) // it will also append tasks from cache
	if err != nil {
		return err
	}
	persistedTasks = append(persistedTasks, singleTask.ToTaskDlInfo())

	key := path.Join(downloaderTasks, id)
	if _, err := db.driver.Set(downloaderCollection, key, persistedTasks); err != nil {
		return err
	}
	// clear cache
	clear(db.taskInfoCache[id])
	db.taskInfoCache[id] = db.taskInfoCache[id][:0]
	return nil
}

func (db *downloaderDB) getTasks(id string) (tasks []TaskDlInfo, err error) {
	db.mtx.RLock()
	defer db.mtx.RUnlock()
	return db.tasks(id)
}

// flushes caches to disk
func (db *downloaderDB) flush(id string) error {
	db.mtx.Lock()
	defer db.mtx.Unlock()

	if len(db.errCache[id]) > 0 {
		errMsgs, err := db.errors(id) // it will also append errors from cache
		if err != nil {
			return err
		}

		key := path.Join(downloaderErrors, id)
		if code, err := db.driver.Set(downloaderCollection, key, errMsgs); err != nil {
			nlog.Errorln(err, code)
			return err
		}

		db.errCache[id] = db.errCache[id][:0]                   // clear cache
		db.errCache[id] = cos.ResetSliceCap(db.errCache[id], 8) // clip cap
	}

	if len(db.taskInfoCache[id]) > 0 {
		persistedTasks, err := db.tasks(id) // it will also append tasks from cache
		if err != nil {
			return err
		}

		key := path.Join(downloaderTasks, id)
		if code, err := db.driver.Set(downloaderCollection, key, persistedTasks); err != nil {
			nlog.Errorln(err, code)
			return err
		}

		db.taskInfoCache[id] = db.taskInfoCache[id][:0]                   // clear cache
		db.taskInfoCache[id] = cos.ResetSliceCap(db.taskInfoCache[id], 8) // clip cap
	}
	return nil
}

func (db *downloaderDB) delete(id string) {
	db.mtx.Lock()
	key := path.Join(downloaderErrors, id)
	db.driver.Delete(downloaderCollection, key)
	key = path.Join(downloaderTasks, id)
	db.driver.Delete(downloaderCollection, key)
	db.mtx.Unlock()
}
