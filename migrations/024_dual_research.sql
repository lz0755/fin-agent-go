CREATE TABLE research_branches (
    run_id text NOT NULL REFERENCES research_runs(run_id),
    actor text NOT NULL CHECK (actor IN ('intel','counter')),
    status text NOT NULL CHECK (status IN ('PENDING','RUNNING','COMPLETED','INSUFFICIENT_EVIDENCE','FAILED','BUDGET_EXHAUSTED','CANCELLED','TIMED_OUT','INTERRUPTED')),
    reason text NOT NULL DEFAULT '',
    started_at timestamptz,
    finished_at timestamptz,
    result jsonb,
    PRIMARY KEY (run_id,actor),
    CHECK ((status IN ('PENDING','RUNNING')) = (finished_at IS NULL)),
    CHECK (status <> 'RUNNING' OR started_at IS NOT NULL),
    CHECK ((status IN ('COMPLETED','INSUFFICIENT_EVIDENCE')) = (result IS NOT NULL))
);

ALTER TABLE research_events DROP CONSTRAINT research_events_kind_check;
ALTER TABLE research_events ADD CHECK (kind IN ('snapshot','started','cancel_requested','reserved','settled','finished','branch'));

CREATE FUNCTION record_research_branch_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM research_runs WHERE run_id=NEW.run_id FOR UPDATE;
    INSERT INTO research_events(run_id,seq,kind,state,reason,name,occurred_at)
    SELECT NEW.run_id,COALESCE(max(seq),0)+1,'branch',NEW.status,NEW.reason,NEW.actor,clock_timestamp()
    FROM research_events WHERE run_id=NEW.run_id;
    RETURN NEW;
END $$;
CREATE TRIGGER research_branch_event AFTER INSERT OR UPDATE OF status ON research_branches
FOR EACH ROW EXECUTE FUNCTION record_research_branch_event();
