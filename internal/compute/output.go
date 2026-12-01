package compute

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"

	"github.com/lz0755/fin-agent-go/internal/analysis"
)

const MaxStderrBytes = 64 << 10

type outputCounts struct {
	stdout, stderr int64
	limitStream    string
}

// Count payload bytes actually copied. An oversized frame is rejected on its
// header, before retaining or consuming any bytes from its payload.
func readOutput(src io.Reader, counts *outputCounts) ([]byte, error) {
	var stdout bytes.Buffer
	var header [8]byte
	for {
		_, err := io.ReadFull(src, header[:])
		if err == io.EOF {
			return stdout.Bytes(), nil
		}
		if err != nil {
			return nil, errors.Join(ErrStream, err)
		}
		if header[1] != 0 || header[2] != 0 || header[3] != 0 {
			return nil, ErrStream
		}
		n := int64(binary.BigEndian.Uint32(header[4:]))
		var dst io.Writer
		var count *int64
		switch header[0] {
		case 1:
			if n > analysis.MaxResultBytes-counts.stdout {
				counts.limitStream = "stdout"
				return nil, ErrOutputLimit
			}
			dst, count = &stdout, &counts.stdout
		case 2:
			if n > MaxStderrBytes-counts.stderr {
				counts.limitStream = "stderr"
				return nil, ErrOutputLimit
			}
			dst, count = io.Discard, &counts.stderr
		default:
			return nil, ErrStream
		}
		copied, err := io.CopyN(dst, src, n)
		*count += copied
		if err != nil {
			return nil, errors.Join(ErrStream, err)
		}
	}
}
