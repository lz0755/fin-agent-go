package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"

	"github.com/lz0755/fin-agent-go/internal/api"
	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/proposal"
)

func researchOperator(configFile, runtimeDir string) api.ResearchAction {
	return func(ctx context.Context, b proposal.Binding, command, id, selection string) (api.HandoffReply, error) {
		var out api.HandoffReply
		exe, err := os.Executable()
		if err != nil {
			return out, err
		}
		bound, err := json.Marshal(b)
		if err != nil {
			return out, err
		}
		cmd := exec.CommandContext(ctx, filepath.Join(filepath.Dir(exe), "fin-research-worker"), "-config", configFile, "-operator-session", string(bound), command, id, selection, runtimeDir)
		cmd.Env = []string{"FIN_DATABASE_URL=" + os.Getenv("FIN_DATABASE_URL")}
		body, err := cmd.Output()
		if ctx.Err() != nil {
			return out, ctx.Err()
		}
		if err != nil {
			return out, err
		}
		if err = config.Decode(body, &out); err != nil {
			return out, err
		}
		switch {
		case out.Status == 200 && out.Code == "" && out.Result.RunID != "":
			return out, nil
		case out.Status >= 400 && out.Status <= 599 && out.Code != "":
			return out, nil
		default:
			return out, errors.New("invalid research worker response")
		}
	}
}
