package compute

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"

	"github.com/lz0755/fin-agent-go/internal/evidence"
	"github.com/parquet-go/parquet-go"
)

type marketRow struct {
	Venue     string `parquet:"venue"`
	Symbol    string `parquet:"symbol"`
	Timeframe string `parquet:"timeframe"`
	OpenTime  int64  `parquet:"open_time"`
	CloseTime int64  `parquet:"close_time"`
	Open      string `parquet:"open"`
	High      string `parquet:"high"`
	Low       string `parquet:"low"`
	Close     string `parquet:"close"`
	Volume    string `parquet:"volume"`
}

type manifest struct {
	Format    string `json:"format"`
	DatasetID string `json:"dataset_id"`
	Venue     string `json:"venue"`
	Symbol    string `json:"symbol"`
	Timeframe string `json:"timeframe"`
	AsOf      int64  `json:"as_of"`
	Rows      int    `json:"rows"`
}

type boundedFile struct {
	dst       io.Writer
	remaining int
}

func (f *boundedFile) Write(p []byte) (int, error) {
	if len(p) > f.remaining {
		return 0, evidence.ErrInvalid
	}
	n, err := f.dst.Write(p)
	f.remaining -= n
	return n, err
}

// writeParquet runs only on a verified archive. Preserve decimal strings exactly, even
// when a close differs in its eighteenth decimal place. Hash the footer as well as rows.
func writeParquet(ctx context.Context, f *os.File, id string, d evidence.Dataset) (string, error) {
	m, err := json.Marshal(manifest{"bars-parquet/v1", id, d.Venue, d.Symbol, d.Timeframe, d.AsOf, len(d.Bars)})
	if err != nil {
		return "", err
	}
	hash := sha256.New()
	out := &boundedFile{io.MultiWriter(f, hash), evidence.MaxBytes}
	w := parquet.NewGenericWriter[marketRow](out, parquet.CreatedBy("fin-agent-go", "1", ""), parquet.KeyValueMetadata("fin.dataset", string(m)))
	batch := make([]marketRow, 0, 256)
	for i, b := range d.Bars {
		batch = append(batch, marketRow{d.Venue, d.Symbol, d.Timeframe, b.OpenTime, b.CloseTime, b.Open, b.High, b.Low, b.Close, b.Volume})
		if len(batch) == cap(batch) || i+1 == len(d.Bars) {
			if err = ctx.Err(); err != nil {
				return "", err
			}
			if _, err = w.Write(batch); err != nil {
				return "", err
			}
			batch = batch[:0]
		}
	}
	if err = w.Close(); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}
