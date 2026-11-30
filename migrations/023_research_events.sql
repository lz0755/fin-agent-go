-- Per-run progress only. Events contain references and lifecycle states. The
-- research journal remains authoritative for evidence, costs and conclusions.
CREATE TABLE research_events (
    run_id text NOT NULL REFERENCES research_runs(run_id),
    seq bigint NOT NULL CHECK(seq > 0),
    kind text NOT NULL CHECK(kind IN ('snapshot','started','cancel_requested','reserved','settled','finished')),
    state text NOT NULL,
    reason text NOT NULL DEFAULT '',
    call_id bigint,
    call_kind text,
    name text,
    occurred_at timestamptz NOT NULL,
    PRIMARY KEY (run_id,seq)
);

-- Pre-upgrade runs have a truthful starting snapshot. Do not manufacture past
-- event order from timestamps for existing or in-flight work.
INSERT INTO research_events(run_id,seq,kind,state,reason,occurred_at)
SELECT run_id,1,'snapshot',status,reason,COALESCE(finished_at,started_at) FROM research_runs;

CREATE FUNCTION append_research_event() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    kind_value text; call_number bigint; call_type text; call_name text;
BEGIN
    IF TG_TABLE_NAME='research_runs' THEN
        IF TG_OP='INSERT' THEN kind_value:='started';
        ELSIF NEW.status IS DISTINCT FROM OLD.status THEN kind_value:='finished';
        ELSIF NEW.cancel_requested AND NOT OLD.cancel_requested THEN kind_value:='cancel_requested';
        ELSE RETURN NEW;
        END IF;
    ELSE
        IF TG_OP='INSERT' THEN kind_value:='reserved';
        ELSIF NEW.status IS DISTINCT FROM OLD.status THEN kind_value:='settled';
        ELSE RETURN NEW;
        END IF;
        call_number:=NEW.id; call_type:=NEW.kind; call_name:=NEW.name;
    END IF;
    -- The owner row serializes sequence allocation, including concurrent
    -- branches. A rolled-back state transition consumes no sequence number.
    PERFORM 1 FROM research_runs WHERE run_id=NEW.run_id FOR UPDATE;
    INSERT INTO research_events(run_id,seq,kind,state,reason,call_id,call_kind,name,occurred_at)
    SELECT NEW.run_id,COALESCE(max(seq),0)+1,kind_value,NEW.status,NEW.reason,
           call_number,call_type,call_name,clock_timestamp()
    FROM research_events WHERE run_id=NEW.run_id;
    RETURN NEW;
END $$;
CREATE TRIGGER research_run_event AFTER INSERT OR UPDATE OF status,cancel_requested ON research_runs
FOR EACH ROW EXECUTE FUNCTION append_research_event();
CREATE TRIGGER research_call_event AFTER INSERT OR UPDATE OF status ON research_calls
FOR EACH ROW EXECUTE FUNCTION append_research_event();
