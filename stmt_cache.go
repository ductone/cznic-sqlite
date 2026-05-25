// Copyright 2026 The Sqlite Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package sqlite // import "modernc.org/sqlite"

import (
	"container/list"
	"database/sql/driver"
	"unsafe"

	"modernc.org/libc"
)

const maxConnStmtCacheEntries = 64

type cachedStmt struct {
	key            string
	pstmt          uintptr
	nParam         int
	positionalOnly bool
	elem           *list.Element
}

func (c *conn) cachedStatement(args []driver.NamedValue, query string) (*cachedStmt, bool, error) {
	if len(args) == 0 {
		return nil, false, nil
	}
	if c.stmtCache != nil {
		if entry := c.stmtCache[query]; entry != nil {
			delete(c.stmtCache, query)
			c.stmtLRU.Remove(entry.elem)
			entry.elem = nil
			return entry, true, nil
		}
	}

	p, err := libc.CString(query)
	if err != nil {
		return nil, false, err
	}
	defer c.free(p)

	psql := p
	pstmt, err := c.prepareV2(&psql)
	if err != nil {
		return nil, false, err
	}
	if pstmt == 0 {
		return nil, false, nil
	}
	if *(*byte)(unsafe.Pointer(psql)) != 0 {
		if err := c.finalize(pstmt); err != nil {
			return nil, false, err
		}
		return nil, false, nil
	}

	nParam, positionalOnly, err := c.parameterInfo(pstmt)
	if err != nil {
		if e := c.finalize(pstmt); e != nil {
			return nil, false, e
		}
		return nil, false, err
	}

	return &cachedStmt{key: query, pstmt: pstmt, nParam: nParam, positionalOnly: positionalOnly}, true, nil
}

func (c *conn) putCachedStatement(entry *cachedStmt) {
	if entry == nil || entry.pstmt == 0 {
		return
	}
	if c.stmtCache == nil {
		c.stmtCache = make(map[string]*cachedStmt, maxConnStmtCacheEntries)
		c.stmtLRU = list.New()
	}
	if old := c.stmtCache[entry.key]; old != nil {
		c.stmtLRU.Remove(old.elem)
		_ = c.finalize(old.pstmt)
	}
	entry.elem = c.stmtLRU.PushFront(entry)
	c.stmtCache[entry.key] = entry

	for c.stmtLRU.Len() > maxConnStmtCacheEntries {
		elem := c.stmtLRU.Back()
		if elem == nil {
			return
		}
		old := elem.Value.(*cachedStmt)
		c.stmtLRU.Remove(elem)
		delete(c.stmtCache, old.key)
		_ = c.finalize(old.pstmt)
	}
}

func (c *conn) discardCachedStatement(entry *cachedStmt) error {
	if entry == nil || entry.pstmt == 0 {
		return nil
	}
	err := c.finalize(entry.pstmt)
	entry.pstmt = 0
	return err
}

func (c *conn) closeStmtCache() (err error) {
	for key, entry := range c.stmtCache {
		if e := c.finalize(entry.pstmt); err == nil {
			err = e
		}
		delete(c.stmtCache, key)
	}
	if c.stmtLRU != nil {
		c.stmtLRU.Init()
	}
	return err
}
