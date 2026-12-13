package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

type Archive struct {
	Pool *pgxpool.Pool
	Dir  string
	Mode config.Mode
}
type Meta struct {
	ID        string `json:"id"`
	Kind      string `json:"kind"`
	Schema    string `json:"schema_version"`
	Venue     string `json:"venue"`
	Symbol    string `json:"symbol,omitempty"`
	Timeframe string `json:"timeframe,omitempty"`
	AsOf      int64  `json:"as_of"`
	Rows      int    `json:"row_count"`
	SHA256    string `json:"sha256"`
}

const metaFields = "id,kind,schema_version,venue,symbol,timeframe,as_of,row_count,sha256"

func scanMeta(row pgx.Row) (Meta, error) {
	var m Meta
	err := row.Scan(&m.ID, &m.Kind, &m.Schema, &m.Venue, &m.Symbol, &m.Timeframe, &m.AsOf, &m.Rows, &m.SHA256)
	if errors.Is(err, pgx.ErrNoRows) {
		return m, evidence.ErrMissing
	}
	return m, err
}
func (s Archive) metadata(ctx context.Context, kind, id string) (Meta, error) {
	if !evidence.DigestPattern.MatchString(id) {
		return Meta{}, evidence.ErrInvalid
	}
	return scanMeta(s.Pool.QueryRow(ctx, "SELECT "+metaFields+" FROM artifacts WHERE id=$1 AND venue=$2 AND kind=$3", id, s.Mode.Venue(), kind))
}

// Link publishes an already fsynced temporary inode without replacing a prior snapshot.
// After a failed DB commit the same content can be indexed on retry.
func (s Archive) publish(data []byte, id string) error {
	if len(data) > evidence.MaxBytes {
		return evidence.ErrInvalid
	}
	if err := os.MkdirAll(s.Dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(s.Dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Chmod(0400)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	path := filepath.Join(s.Dir, id+".json")
	if err = os.Link(f.Name(), path); errors.Is(err, os.ErrExist) {
		existing, readErr := s.loadFile(id)
		if readErr != nil {
			return readErr
		}
		if !bytes.Equal(existing, data) {
			return evidence.ErrCorrupt
		}
	} else if err != nil {
		return err
	}
	dir, err := os.Open(s.Dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
func (s Archive) loadFile(id string) ([]byte, error) {
	f, err := os.Open(filepath.Join(s.Dir, id+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s", evidence.ErrMissing, id)
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, evidence.MaxBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > evidence.MaxBytes || evidence.Hash(b) != id {
		return nil, fmt.Errorf("%w: %s", evidence.ErrCorrupt, id)
	}
	return b, nil
}

func (s Archive) save(ctx context.Context, m Meta, value any, news []evidence.Item) (Meta, error) {
	b, err := json.Marshal(value)
	if err != nil {
		return Meta{}, err
	}
	m.ID = evidence.Hash(b)
	m.SHA256 = m.ID
	err = pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		// Hold the same table lock as an insert while publishing the file.
		// Concurrent publishers remain compatible, retention must wait.
		if _, err := tx.Exec(ctx, "LOCK TABLE artifacts IN ROW EXCLUSIVE MODE"); err != nil {
			return err
		}
		if err := s.publish(b, m.ID); err != nil {
			return err
		}
		// Concurrent publishers can conflict on either the ID or its unique storage_ref.
		// Re-read and compare all metadata before an existing row counts as this artifact.
		added, err := tx.Exec(ctx, `INSERT INTO artifacts(id,kind,schema_version,venue,symbol,timeframe,as_of,row_count,storage_ref,sha256)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$1 || '.json',$1) ON CONFLICT DO NOTHING`, m.ID, m.Kind, m.Schema, m.Venue, m.Symbol, m.Timeframe, m.AsOf, m.Rows)
		if err != nil {
			return err
		}
		actual, err := scanMeta(tx.QueryRow(ctx, "SELECT "+metaFields+" FROM artifacts WHERE id=$1", m.ID))
		if err != nil {
			return err
		}
		if actual != m {
			return evidence.ErrCorrupt
		}
		return indexNews(ctx, tx, m, news, added.RowsAffected() == 1)
	})
	if err != nil {
		return Meta{}, err
	}
	return m, nil
}

func datasetMeta(d evidence.Dataset) Meta {
	return Meta{Kind: "dataset", Schema: d.Schema, Venue: d.Venue, Symbol: d.Symbol, Timeframe: d.Timeframe, AsOf: d.AsOf, Rows: len(d.Bars)}
}
func newsMeta(n evidence.News, count int) Meta {
	return Meta{Kind: "news", Schema: n.Schema, Venue: n.Venue, AsOf: n.FetchedAt, Rows: count}
}
func (s Archive) SaveDataset(ctx context.Context, d evidence.Dataset) (Meta, error) {
	if err := d.Validate(s.Mode); err != nil {
		return Meta{}, err
	}
	return s.save(ctx, datasetMeta(d), d, nil)
}
func (s Archive) SaveNews(ctx context.Context, n evidence.News) (Meta, error) {
	// Replay copies are admitted only by ImportNewsRecording after checking the original archive.
	if n.OriginID != "" {
		return Meta{}, evidence.ErrScope
	}
	items, err := n.Items(s.Mode, n.FetchedAt)
	if err != nil {
		return Meta{}, err
	}
	return s.save(ctx, newsMeta(n, len(items)), n, items)
}

func (s Archive) Read(ctx context.Context, kind, id string) (Meta, json.RawMessage, error) {
	m, err := s.metadata(ctx, kind, id)
	if err != nil {
		return Meta{}, nil, err
	}
	b, err := s.loadFile(id)
	if err != nil {
		return m, nil, err
	}
	var expected Meta
	switch kind {
	case "dataset":
		var d evidence.Dataset
		if config.Decode(b, &d) != nil || d.Validate(s.Mode) != nil {
			return m, nil, evidence.ErrCorrupt
		}
		expected = datasetMeta(d)
	case "news":
		var n evidence.News
		if config.Decode(b, &n) != nil {
			return m, nil, evidence.ErrCorrupt
		}
		items, err := n.Items(s.Mode, n.FetchedAt)
		if err != nil {
			return m, nil, evidence.ErrCorrupt
		}
		expected = newsMeta(n, len(items))
	default:
		return m, nil, evidence.ErrInvalid
	}
	expected.ID = id
	expected.SHA256 = id
	if expected != m {
		return m, nil, evidence.ErrCorrupt
	}
	return m, b, nil
}
func (s Archive) List(ctx context.Context, kind string) ([]Meta, error) {
	rows, err := s.Pool.Query(ctx, "SELECT "+metaFields+" FROM artifacts WHERE kind=$1 AND venue=$2 ORDER BY as_of DESC,id LIMIT 100", kind, s.Mode.Venue())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list := []Meta{}
	for rows.Next() {
		m, err := scanMeta(rows)
		if err != nil {
			return nil, err
		}
		list = append(list, m)
	}
	return list, rows.Err()
}
