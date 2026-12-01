package risk

import "github.com/lz0755/fin-agent-go/internal/evidence"

const (
	DrawdownHalt     Reason = "DAILY_DRAWDOWN_HALT"
	BaselineRequired Reason = "DAILY_BASELINE_REQUIRED"
)

// Drawdown captures the baseline of this observation and the first breach in this epoch.
// A later UTC day can have a new baseline while the original halt remains in force.
type Drawdown struct {
	BaselineAt      int64  `json:"baseline_at,omitempty"`
	BaselineNAV     string `json:"baseline_nav_usdt,omitempty"`
	HaltAt          int64  `json:"halt_at,omitempty"`
	HaltBaselineAt  int64  `json:"halt_baseline_at,omitempty"`
	HaltBaselineNAV string `json:"halt_baseline_nav_usdt,omitempty"`
	HaltNAV         string `json:"halt_nav_usdt,omitempty"`
}

func (d Drawdown) Admission(side string, observed, at int64) Reason {
	if side == "BUY" && d.HaltAt != 0 {
		return DrawdownHalt
	}
	if evidence.UTCDay(observed) != evidence.UTCDay(at) || (side == "BUY" && d.BaselineAt == 0) {
		return BaselineRequired
	}
	return Allow
}
