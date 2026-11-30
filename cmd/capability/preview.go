package main

import (
	"encoding/json"
	"errors"
	"io"
	"os"

	"github.com/lz0755/fin-agent-go/internal/config"
	"github.com/lz0755/fin-agent-go/internal/proposal"
)

type proposalFixture struct {
	ProposalID string                `json:"proposal_id"`
	Binding    proposal.Binding      `json:"binding"`
	IssuedAt   int64                 `json:"issued_at"`
	Rules      proposal.RuleSnapshot `json:"rules"`
	Draft      proposal.Draft        `json:"draft"`
	Revision   *struct {
		IssuedAt    int64  `json:"issued_at"`
		QuoteAmount string `json:"quote_amount"`
	} `json:"revision,omitempty"`
}

type reviewedTerms struct {
	proposal.Version
	GrossNotional string `json:"gross_notional_usdt"`
}

func previewProposal(path string, out io.Writer) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	const limit = 1 << 20
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return err
	}
	if len(data) > limit {
		return errors.New("proposal fixture exceeds 1 MiB")
	}
	var f proposalFixture
	if err := config.Decode(data, &f); err != nil {
		return err
	}
	if f.Binding.Environment != config.Replay {
		return errors.New("preview-proposal requires a replay fixture")
	}
	v, err := proposal.New(f.ProposalID, f.Binding, f.IssuedAt, f.Draft, f.Rules)
	if err != nil {
		return err
	}
	versions := []proposal.Version{v}
	if rev := f.Revision; rev != nil {
		next, err := v.ReviseAmount(v.Reference(), f.Binding, rev.IssuedAt, rev.QuoteAmount, f.Rules)
		if err != nil {
			return err
		}
		versions = append(versions, next)
	}
	var result struct {
		Versions []reviewedTerms `json:"versions"`
	}
	for _, version := range versions {
		if err := version.CheckReview(version.Reference(), f.Binding, version.Payload.IssuedAt, f.Rules); err != nil {
			return err
		}
		gross, err := version.Payload.GrossNotional()
		if err != nil {
			return err
		}
		result.Versions = append(result.Versions, reviewedTerms{version, gross})
	}
	return json.NewEncoder(out).Encode(result)
}
