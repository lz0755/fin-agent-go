package computeclient

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/store"
)

func TestClientRejectsWrongReceipts(t *testing.T) {
	const job = "case-1"
	run := strings.Repeat("1", 32)
	dataset := strings.Repeat("a", 64)
	file := strings.Repeat("b", 64)
	fields := fmt.Sprintf(`"job_id":%q,"run_id":%q,"dataset_id":%q,"tool_id":"fixed-indicators/v1","input_sha256":%q,"state":"SUCCEEDED","cleanup_status":"CLEAN","container_absent":true`, job, run, dataset, file)
	audit := "{" + fields + `,"indicators":{"quality_status":"OK"}}`
	post := `{"job_id":"case-1","indicators":{"quality_status":"OK"}}`
	for _, tc := range []struct{ name, id, post, audit string }{
		{"missing attempt", "", post, audit},
		{"invalid attempt", "other", post, audit},
		{"wrong POST job", run, strings.Replace(post, job, "peer", 1), audit},
		{"duplicate JSON member", run, strings.Replace(post, `"job_id"`, `"job_id":"other","job_id"`, 1), audit},
		{"different attempt", run, post, strings.Replace(audit, run, strings.Repeat("2", 32), 1)},
		{"unconfirmed cleanup", run, post, strings.Replace(audit, "CLEAN", "PENDING", 1)},
		{"wrong dataset", run, post, strings.Replace(audit, dataset, file, 1)},
		{"invalid file identity", run, post, strings.Replace(audit, file, "?", 1)},
		{"container still present", run, post, strings.Replace(audit, "true", "false", 1)},
		{"mismatched numerical reply", run, post, strings.Replace(audit, "OK", "DEGRADED", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, err := os.MkdirTemp("", "compute-client-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			sock := filepath.Join(dir, "worker")
			l, err := net.Listen("unix", sock)
			if err != nil {
				t.Fatal(err)
			}
			server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == "POST" && r.URL.Path == "/v1/jobs":
					w.Header().Set("X-Compute-Run-ID", tc.id)
					fmt.Fprint(w, tc.post)
				case r.Method == "GET" && r.URL.Path == "/v1/jobs/"+job+"/attempts/"+run:
					fmt.Fprint(w, tc.audit)
				default:
					http.NotFound(w, r)
				}
			})}
			defer server.Close()
			go server.Serve(l)
			result, err := Calculate(t.Context(), sock, store.Archive{Mode: config.Replay}, job, dataset)
			var failure *Failure
			if !errors.As(err, &failure) || failure.Code != "INVALID_COMPUTE_RECEIPT" || result.JobID != "" {
				t.Fatal(result, err)
			}
		})
	}
}
