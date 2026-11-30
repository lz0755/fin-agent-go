package analysis

import (
	"encoding/json"
	"time"
)

const FixedToolID = "fixed-indicators/v1"

// JobRequest is the entire input contract shared by the caller and fixed worker.
type JobRequest struct {
	JobID      string                     `json:"job_id"`
	DatasetID  string                     `json:"dataset_id"`
	ToolID     string                     `json:"tool_id"`
	Parameters map[string]json.RawMessage `json:"parameters"`
	Deadline   time.Time                  `json:"deadline"`
}
