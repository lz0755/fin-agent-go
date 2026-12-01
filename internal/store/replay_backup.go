package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/evidence"
)

const backupFormat = "fin-agent-replay-backup/v1"
const manifestLimit = 32 << 20

type BackupArtifact struct {
	ID   string `json:"id"`
	Kind string `json:"kind"`
}
type BackupManifest struct {
	Format     string           `json:"format"`
	Account    string           `json:"account_id"`
	Epoch      int64            `json:"account_epoch"`
	At         int64            `json:"backup_at"`
	DumpSHA256 string           `json:"dump_sha256"`
	Artifacts  []BackupArtifact `json:"artifacts"`
}

func backupScope(ctx context.Context, tx pgx.Tx, account string) (int64, error) {
	var epoch int64
	var dedicated bool
	err := tx.QueryRow(ctx, `SELECT COALESCE(max(epoch) FILTER(WHERE active),0),COALESCE(bool_and(mode='replay' AND account_id=$1),false)
        FROM public.account_epochs`, account).Scan(&epoch, &dedicated)
	if err == nil && (!dedicated || epoch < 1) {
		return 0, evidence.ErrScope
	}
	return epoch, err
}

func backupArtifacts(ctx context.Context, tx pgx.Tx) ([]BackupArtifact, error) {
	rows, err := tx.Query(ctx, "SELECT id,kind,venue FROM public.artifacts ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []BackupArtifact{}
	for rows.Next() {
		var a BackupArtifact
		var venue string
		if err = rows.Scan(&a.ID, &a.Kind, &venue); err != nil {
			return nil, err
		}
		if venue != config.Replay.Venue() {
			return nil, evidence.ErrScope
		}
		items = append(items, a)
	}
	return items, rows.Err()
}

// Keep the first diagnostic line bounded even when an archive has many warnings.
type backupDiagnostic struct{ prefix bytes.Buffer }

func (d *backupDiagnostic) Write(p []byte) (int, error) {
	n := len(p)
	_, _ = d.prefix.Write(p[:min(n, 1024-d.prefix.Len())])
	return n, nil
}

// Stream the archive through the local client. The database password stays off the command line.
func pgTool(ctx context.Context, conn *pgx.Conn, name string, in io.Reader, out io.Writer, args ...string) error {
	db := conn.Config()
	if err := requireLocalDatabase(db); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, name, args...)
	// Pin both clients to the same endpoint even when the application DSN contains local fallbacks.
	wire := conn.PgConn().Conn()
	peer := wire.RemoteAddr()
	ssl := "disable"
	host, port, hostaddr := "", "", ""
	if peer.Network() == "unix" {
		host = filepath.Dir(peer.String())
		var ok bool
		port, ok = strings.CutPrefix(filepath.Base(peer.String()), ".s.PGSQL.")
		if !ok {
			return errors.New("unknown PostgreSQL socket address")
		}
	} else {
		var err error
		hostaddr, port, err = net.SplitHostPort(peer.String())
		if err != nil {
			return err
		}
		host = hostaddr
		if secured, ok := wire.(*tls.Conn); ok {
			cs := secured.ConnectionState()
			if cs.ServerName != "" {
				host = cs.ServerName
			}
			ssl = "require"
			if len(cs.VerifiedChains) > 0 {
				ssl = "verify-full"
			} else if db.TLSConfig != nil && (db.TLSConfig.VerifyPeerCertificate != nil || db.TLSConfig.VerifyConnection != nil) {
				ssl = "verify-ca"
			}
		}
	}
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "LC_ALL=C", "PGHOST=" + host, "PGPORT=" + port, "PGHOSTADDR=" + hostaddr,
		"PGDATABASE=" + db.Database, "PGUSER=" + db.User, "PGPASSWORD=" + db.Password, "PGSSLMODE=" + ssl}
	for _, key := range []string{"PGSSLROOTCERT", "PGSSLCERT", "PGSSLKEY"} {
		if val, ok := os.LookupEnv(key); ok {
			cmd.Env = append(cmd.Env, key+"="+val)
		}
	}
	var diagnostic backupDiagnostic
	cmd.Stdin, cmd.Stdout, cmd.Stderr = in, out, &diagnostic
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line, _, _ := strings.Cut(strings.TrimSpace(diagnostic.prefix.String()), "\n")
		return fmt.Errorf("%s: %w: %.500s", name, err, line)
	}
	return nil
}

func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func writeNew(path string, write func(*os.File) error) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err = write(f); err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

// Manifest publication is the commit point. pg_dump and the list of immutable files use the same exported MVCC snapshot.
func (a Archive) BackupReplay(ctx context.Context, account, dest string) (BackupManifest, error) {
	var m BackupManifest
	if a.Mode != config.Replay || !config.ValidIdentifier(account) {
		return m, evidence.ErrScope
	}
	if err := os.Mkdir(dest, 0700); err != nil {
		return m, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.RemoveAll(dest)
		}
	}()
	files := filepath.Join(dest, "snapshots")
	if err := os.Mkdir(files, 0700); err != nil {
		return m, err
	}
	err := pgx.BeginTxFunc(ctx, a.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if err := requireOrdinaryDatabase(ctx, tx); err != nil {
			return err
		}
		var supported bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM public.schema_migrations WHERE name='013_replay_stream.sql')").Scan(&supported); err != nil {
			return err
		}
		if !supported {
			return errors.New("migrate the source database before creating a replay backup")
		}
		var snapshot, schema string
		if err := tx.QueryRow(ctx, `SELECT pg_export_snapshot(),(extract(epoch FROM transaction_timestamp())*1000)::bigint,current_schema()`).Scan(&snapshot, &m.At, &schema); err != nil {
			return err
		}
		if schema != "public" {
			return errors.New("backup requires the dedicated application database in schema public")
		}
		var err error
		m.Format, m.Account = backupFormat, account
		if m.Epoch, err = backupScope(ctx, tx, account); err != nil {
			return err
		}
		if m.Artifacts, err = backupArtifacts(ctx, tx); err != nil {
			return err
		}
		digest := sha256.New()
		err = writeNew(filepath.Join(dest, "database.dump"), func(f *os.File) error {
			return pgTool(ctx, tx.Conn(), "pg_dump", nil, io.MultiWriter(f, digest),
				"--format=custom", "--schema=public", "--no-owner", "--no-privileges", "--no-tablespaces", "--no-password", "--snapshot="+snapshot)
		})
		if err != nil {
			return err
		}
		m.DumpSHA256 = fmt.Sprintf("%x", digest.Sum(nil))
		for _, item := range m.Artifacts {
			b, err := a.loadFile(item.ID)
			if err != nil {
				return fmt.Errorf("%s %s: %w", item.Kind, item.ID, err)
			}
			if err = writeNew(filepath.Join(files, item.ID+".json"), func(f *os.File) error { _, err := f.Write(b); return err }); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return m, err
	}
	if err = syncDir(files); err != nil {
		return m, err
	}
	raw, err := json.Marshal(m)
	if err != nil || len(raw) > manifestLimit {
		return m, evidence.ErrInvalid
	}
	if err = writeNew(filepath.Join(dest, "manifest.json"), func(f *os.File) error { _, err := f.Write(raw); return err }); err != nil {
		return m, err
	}
	if err = syncDir(dest); err != nil {
		return m, err
	}
	if err = syncDir(filepath.Dir(dest)); err != nil {
		return m, err
	}
	committed = true
	return m, nil
}

func readManifest(root *os.Root) (BackupManifest, string, error) {
	var m BackupManifest
	f, err := openRegular(root, "manifest.json")
	if err != nil {
		return m, "", err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, manifestLimit+1))
	if err != nil {
		return m, "", err
	}
	if len(b) > manifestLimit || config.Decode(b, &m) != nil || m.Format != backupFormat || !config.ValidIdentifier(m.Account) ||
		m.Epoch < 1 || !evidence.ValidTime(m.At) || !evidence.DigestPattern.MatchString(m.DumpSHA256) || m.Artifacts == nil {
		return m, "", evidence.ErrInvalid
	}
	prev := ""
	for _, item := range m.Artifacts {
		if item.ID <= prev || !evidence.DigestPattern.MatchString(item.ID) || (item.Kind != "dataset" && item.Kind != "news") {
			return m, "", evidence.ErrInvalid
		}
		prev = item.ID
	}
	return m, evidence.Hash(b), nil
}
