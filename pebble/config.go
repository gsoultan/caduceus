// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pebble

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	pb "github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// Compression names how tables are compressed.
type Compression uint8

// The compression settings, from fastest to smallest.
const (
	// CompressionDefault is CompressionBalanced.
	CompressionDefault Compression = iota
	// CompressionNone stores blocks as they are.
	CompressionNone
	// CompressionFastest uses the fastest codec on every level.
	CompressionFastest
	// CompressionBalanced uses the fastest codec on the upper levels and
	// zstd on the two lowest, where most of the data lives.
	CompressionBalanced
	// CompressionGood trades more CPU in compactions for less disk.
	CompressionGood
)

// defaultCacheSize is the block cache when the Config sets none.
const defaultCacheSize = 64 << 20

// Config says how to open a store.
type Config struct {
	// Dir is the store's directory. It is ignored when InMemory is set.
	Dir string
	// InMemory keeps the whole store in memory; it is gone on Close.
	InMemory bool
	// ReadOnly opens an existing store for reading only.
	ReadOnly bool
	// MustExist refuses to create a store where none is.
	MustExist bool
	// NoSync acknowledges a write once it is in the write-ahead log's
	// buffer, before it reaches the disk: much faster, and a crash of the
	// machine (not of the process) can lose the last writes.
	NoSync bool
	// DisableWAL writes no log at all: a crash loses what was not flushed.
	DisableWAL bool
	// CacheSize is the block cache in bytes, 64 MiB if zero. Pebble's own
	// default of 8 MiB is less than its memtables reserve from the cache, so
	// that with it nothing is cached and every read decompresses its blocks
	// again.
	CacheSize int64
	// MemTableSize is the size of a memtable in bytes; Pebble's 4 MiB if
	// zero.
	MemTableSize uint64
	// MaxOpenFiles bounds the table files held open; Pebble's 1000 if zero.
	MaxOpenFiles int
	// L0CompactionThreshold is how many files level 0 may hold, counting
	// overlapping ones, before it is compacted: Pebble's 4 if zero. Lower
	// keeps fewer, smaller files there, for less read amplification and
	// less disk held by overwritten values, at the cost of more compactions.
	L0CompactionThreshold int
	// Compression is how tables are compressed.
	Compression Compression
	// BloomBits is the bits per key of the Bloom filter each table carries,
	// which lets a read of a key skip the tables that cannot hold it: 10 if
	// zero (a 1% false-positive rate, for 1.25 bytes a key), none if
	// negative.
	BloomBits int
	// Options, if set, is called last with the options Open will use, to set
	// anything the fields above do not.
	Options func(*pb.Options)
}

// ParseConfig reads a connection string:
//
//	pebble:///var/lib/app/kv           an absolute directory
//	pebble://data/kv  or  pebble:data/kv  a directory relative to the working one
//	pebble://?memory=true              an in-memory store
//
// followed by any of: memory, read_only, must_exist, sync (true by default),
// disable_wal (true or false); cache_size, memtable_size (bytes, with an
// optional KB, MB, GB, KiB, MiB or GiB); max_open_files;
// l0_compaction_threshold; bloom_bits (bits per key, 0 for no filter); and
// compression (none, fastest, balanced, good).
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, ":")
	if !ok || !strings.EqualFold(scheme, "pebble") {
		return nil, fmt.Errorf("%w: it needs the scheme pebble:", ErrInvalidConnString)
	}
	rest = strings.TrimPrefix(rest, "//")
	path, query, _ := strings.Cut(rest, "?")
	dir, err := url.PathUnescape(path)
	if err != nil {
		return nil, fmt.Errorf("%w: the path is not escaped properly", ErrInvalidConnString)
	}
	// pebble:///C:/data is C:/data on Windows.
	if len(dir) >= 3 && dir[0] == '/' && dir[2] == ':' && isLetter(dir[1]) {
		dir = dir[1:]
	}
	c := &Config{Dir: dir}
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, fmt.Errorf("%w: the options are not escaped properly", ErrInvalidConnString)
	}
	for name, vs := range values {
		v := vs[len(vs)-1]
		var err error
		switch name {
		case "memory":
			c.InMemory, err = strconv.ParseBool(v)
		case "read_only":
			c.ReadOnly, err = strconv.ParseBool(v)
		case "must_exist":
			c.MustExist, err = strconv.ParseBool(v)
		case "sync":
			var sync bool
			sync, err = strconv.ParseBool(v)
			c.NoSync = !sync
		case "disable_wal":
			c.DisableWAL, err = strconv.ParseBool(v)
		case "cache_size":
			var n uint64
			n, err = parseSize(v)
			if err == nil && n > 1<<62 {
				err = errors.New("too large")
			}
			c.CacheSize = int64(n)
		case "memtable_size":
			c.MemTableSize, err = parseSize(v)
			// Pebble's limit on a memtable.
			if err == nil && c.MemTableSize > 4<<30-1 {
				err = errors.New("too large")
			}
		case "max_open_files":
			var n int64
			n, err = strconv.ParseInt(v, 10, 32)
			if err == nil && n < 0 {
				err = errors.New("negative")
			}
			c.MaxOpenFiles = int(n)
		case "l0_compaction_threshold":
			var n int64
			n, err = strconv.ParseInt(v, 10, 32)
			if err == nil && n < 0 {
				err = errors.New("negative")
			}
			c.L0CompactionThreshold = int(n)
		case "bloom_bits":
			var n int64
			n, err = strconv.ParseInt(v, 10, 16)
			switch {
			case err != nil:
			case n < 0:
				err = errors.New("negative")
			case n == 0:
				c.BloomBits = -1
			default:
				c.BloomBits = int(n)
			}
		case "compression":
			switch strings.ToLower(v) {
			case "none":
				c.Compression = CompressionNone
			case "fastest", "snappy":
				c.Compression = CompressionFastest
			case "balanced", "":
				c.Compression = CompressionBalanced
			case "good", "zstd":
				c.Compression = CompressionGood
			default:
				err = errors.New("unknown")
			}
		default:
			return nil, fmt.Errorf("%w: unknown option %q", ErrInvalidConnString, name)
		}
		if err != nil {
			return nil, fmt.Errorf("%w: option %s: %v", ErrInvalidConnString, name, err)
		}
	}
	if c.Dir == "" && !c.InMemory {
		return nil, fmt.Errorf("%w: it needs a directory, or memory=true", ErrInvalidConnString)
	}
	return c, nil
}

func isLetter(b byte) bool { return b|0x20 >= 'a' && b|0x20 <= 'z' }

// parseSize reads a count of bytes with an optional unit.
func parseSize(s string) (uint64, error) {
	units := []struct {
		suffix string
		mult   uint64
	}{
		{"KiB", 1 << 10}, {"MiB", 1 << 20}, {"GiB", 1 << 30}, {"TiB", 1 << 40},
		{"KB", 1e3}, {"MB", 1e6}, {"GB", 1e9}, {"TB", 1e12},
		{"K", 1 << 10}, {"M", 1 << 20}, {"G", 1 << 30}, {"B", 1},
	}
	mult := uint64(1)
	for _, u := range units {
		if len(s) > len(u.suffix) && strings.EqualFold(s[len(s)-len(u.suffix):], u.suffix) {
			s, mult = strings.TrimSpace(s[:len(s)-len(u.suffix)]), u.mult
			break
		}
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, errors.New("not a size")
	}
	if n > (1<<63)/mult {
		return 0, errors.New("too large")
	}
	return n * mult, nil
}

// options turns the Config into Pebble's. The closer, if not nil, is the
// disk-health checker's, to close once the store is closed or fails to open:
// Pebble's own leaks its goroutine when Open fails.
func (c *Config) options() (*pb.Options, io.Closer, error) {
	o := &pb.Options{
		ReadOnly:              c.ReadOnly,
		ErrorIfNotExists:      c.MustExist,
		DisableWAL:            c.DisableWAL,
		CacheSize:             c.CacheSize,
		MemTableSize:          c.MemTableSize,
		MaxOpenFiles:          c.MaxOpenFiles,
		L0CompactionThreshold: c.L0CompactionThreshold,
		FormatMajorVersion:    pb.FormatDefault,
	}
	if o.CacheSize == 0 {
		o.CacheSize = defaultCacheSize
	}
	if c.InMemory {
		o.FS = vfs.NewMem()
	} else if c.Dir == "" {
		return nil, nil, errors.New("pebble: Config.Dir is empty")
	}
	// A new store starts at the newest format, whose columnar blocks are
	// smaller and faster to read; an existing one is not moved, since that
	// cannot be undone.
	if c.InMemory || !exists(c.Dir) {
		o.FormatMajorVersion = pb.FormatNewest
	}
	switch c.Compression {
	case CompressionNone:
		o.ApplyCompressionSettings(func() pb.DBCompressionSettings { return pb.DBCompressionNone })
	case CompressionFastest:
		o.ApplyCompressionSettings(func() pb.DBCompressionSettings { return pb.DBCompressionFastest })
	case CompressionGood:
		o.ApplyCompressionSettings(func() pb.DBCompressionSettings { return pb.DBCompressionGood })
	default:
		o.ApplyCompressionSettings(func() pb.DBCompressionSettings { return pb.DBCompressionBalanced })
	}
	if bits := c.BloomBits; bits >= 0 {
		if bits == 0 {
			bits = 10
		}
		for i := range o.Levels {
			o.Levels[i].FilterPolicy = bloom.FilterPolicy(bits)
		}
	}
	if c.Options != nil {
		c.Options(o)
	}
	if o.Logger == nil && o.LoggerAndTracer == nil {
		o.Logger = quietLogger{}
	}
	var closer io.Closer
	if o.FS == nil {
		o.FS, closer = vfs.WithDiskHealthChecks(vfs.Default, 5*time.Second, nil, func(info vfs.DiskSlowInfo) {
			if l := o.EventListener; l != nil && l.DiskSlow != nil {
				l.DiskSlow(info)
			}
		})
	}
	return o, closer, nil
}

// quietLogger drops Pebble's informational lines, such as the WALs it found
// at each open, and passes on its errors and fatal errors.
type quietLogger struct{}

func (quietLogger) Infof(string, ...any) {}

func (quietLogger) Errorf(format string, args ...any) { pb.DefaultLogger.Errorf(format, args...) }

func (quietLogger) Fatalf(format string, args ...any) { pb.DefaultLogger.Fatalf(format, args...) }

// exists reports whether dir holds a Pebble store.
func exists(dir string) bool {
	_, err := pb.Peek(dir, vfs.Default)
	if err == nil {
		return true
	}
	// Peek fails on a missing directory and on one with no store; anything
	// else (permissions) is left for Open to report, at the default format.
	_, statErr := os.Stat(dir)
	return statErr != nil && !os.IsNotExist(statErr)
}
