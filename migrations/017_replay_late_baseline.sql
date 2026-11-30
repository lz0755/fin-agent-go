-- A baseline established after a missed UTC boundary while halted retains its independent review.
ALTER TABLE daily_baselines ADD COLUMN late_review_hash text REFERENCES replay_risk_reviews(review_hash);
