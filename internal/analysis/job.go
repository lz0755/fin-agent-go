package analysis

import (
	"encoding/json"
	"time"
)

const FixedToolID = "fixed-indicators/v1"

// ValidParameters accepts defaults or an exact restatement of v1 parameters.
func ValidParameters(parameters map[string]json.RawMessage) bool {
	if parameters == nil {
		return false
	}
	for key, raw := range parameters {
		want, ok := fixedParameters[key]
		if !ok || string(raw) != want {
			return false
		}
	}
	return true
}

var fixedParameters = map[string]string{
	"rsi_period": "14", "bollinger_period": "20", "bollinger_multiplier": "2",
	"bollinger_ddof": "0", "volatility_period": "20", "volatility_ddof": "1", "annualized": "false",
}

// JobRequest is the entire input contract shared by the caller and fixed worker.
type JobRequest struct {
	JobID      string                     `json:"job_id"`
	DatasetID  string                     `json:"dataset_id"`
	ToolID     string                     `json:"tool_id"`
	Parameters map[string]json.RawMessage `json:"parameters"`
	Deadline   time.Time                  `json:"deadline"`
}
