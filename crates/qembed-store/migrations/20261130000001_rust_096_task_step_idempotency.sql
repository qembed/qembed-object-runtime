-- RUST-096: durable step identity and completed-step replay suppression.
-- Mirrors qembed/qembed-sql's canonical Task step execution contract.

CREATE TABLE IF NOT EXISTS task_step_executions (
    tenant_id UUID NOT NULL,
    object_id UUID NOT NULL,
    task_id UUID NOT NULL,
    step_index INTEGER NOT NULL CHECK (step_index >= 0),
    invocation_id UUID NOT NULL,
    idempotency_key TEXT NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 200),
    input_hash BYTEA NOT NULL CHECK (octet_length(input_hash) = 32),
    status TEXT NOT NULL CHECK (status IN ('Started','Completed')),
    result JSONB,
    completed_step_index INTEGER,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, object_id, task_id, step_index),
    UNIQUE (tenant_id, object_id, task_id, idempotency_key),
    FOREIGN KEY (tenant_id, object_id, task_id, invocation_id)
        REFERENCES task_invocations(tenant_id, object_id, task_id, invocation_id),
    FOREIGN KEY (tenant_id, object_id, task_id, completed_step_index)
        REFERENCES task_checkpoints(tenant_id, object_id, task_id, step_index),
    CHECK ((status = 'Started' AND result IS NULL
            AND completed_step_index IS NULL AND completed_at IS NULL)
        OR (status = 'Completed' AND result IS NOT NULL
            AND completed_step_index = step_index AND completed_at IS NOT NULL))
);

CREATE OR REPLACE FUNCTION task_step_execution_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $task_step_execution_guard$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.status <> 'Started' OR NEW.result IS NOT NULL
           OR NEW.completed_step_index IS NOT NULL OR NEW.completed_at IS NOT NULL THEN
            RAISE EXCEPTION 'Task step execution must start in Started state'
                USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;
    IF (NEW.tenant_id, NEW.object_id, NEW.task_id, NEW.step_index,
        NEW.invocation_id, NEW.idempotency_key, NEW.input_hash, NEW.started_at)
       IS DISTINCT FROM
       (OLD.tenant_id, OLD.object_id, OLD.task_id, OLD.step_index,
        OLD.invocation_id, OLD.idempotency_key, OLD.input_hash, OLD.started_at) THEN
        RAISE EXCEPTION 'Task step execution identity is immutable'
            USING ERRCODE = '55000';
    END IF;
    IF OLD.status <> 'Started' OR NEW.status <> 'Completed'
       OR NEW.completed_step_index <> NEW.step_index
       OR NEW.result IS NULL OR NEW.completed_at IS NULL THEN
        RAISE EXCEPTION 'Task step execution may transition Started -> Completed exactly once'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END
$task_step_execution_guard$;

DROP TRIGGER IF EXISTS trg_task_step_execution_guard ON task_step_executions;
CREATE TRIGGER trg_task_step_execution_guard
    BEFORE INSERT OR UPDATE OR DELETE ON task_step_executions
    FOR EACH ROW EXECUTE FUNCTION task_step_execution_guard();

ALTER TABLE task_step_executions ENABLE ROW LEVEL SECURITY;
ALTER TABLE task_step_executions FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON task_step_executions;
CREATE POLICY tenant_isolation ON task_step_executions TO qembed_runtime
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
GRANT SELECT, INSERT, UPDATE ON task_step_executions TO qembed_runtime;
