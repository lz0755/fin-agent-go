package research

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const workflowVersion = "capability/v1"

type Checkpoints struct{ Pool *pgxpool.Pool }

func (s Checkpoints) Get(ctx context.Context, id string) ([]byte, bool, error) {
	var b []byte
	err := s.Pool.QueryRow(ctx, "SELECT payload FROM research_checkpoints WHERE workflow_version=$1 AND checkpoint_id=$2", workflowVersion, id).Scan(&b)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	return b, err == nil, err
}
func (s Checkpoints) Set(ctx context.Context, id string, b []byte) error {
	_, err := s.Pool.Exec(ctx, `INSERT INTO research_checkpoints VALUES($1,$2,$3)
	ON CONFLICT(workflow_version,checkpoint_id) DO UPDATE SET payload=EXCLUDED.payload`, workflowVersion, id, b)
	return err
}
