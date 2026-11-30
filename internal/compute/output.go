package compute

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"

	"github.com/lz0755/fin-agent-go/internal/analysis"
)

const MaxStderrBytes = 64 << 10

// Docker's non-TTY attach protocol prefixes each payload with an 8-byte header.
// Bound each stream before copying any payload, including a single oversized frame.
func readOutput(src io.Reader) ([]byte, error) {
	var stdout bytes.Buffer
	stderrLeft := uint64(MaxStderrBytes)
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
		n := uint64(binary.BigEndian.Uint32(header[4:]))
		var dst io.Writer
		switch header[0] {
		case 1:
			if n > uint64(analysis.MaxResultBytes-stdout.Len()) {
				return nil, ErrOutputLimit
			}
			dst = &stdout
		case 2:
			if n > stderrLeft {
				return nil, ErrOutputLimit
			}
			stderrLeft -= n
			dst = io.Discard
		default:
			return nil, ErrStream
		}
		if _, err = io.CopyN(dst, src, int64(n)); err != nil {
			return nil, errors.Join(ErrStream, err)
		}
	}
}
