-- RUST-094: tenant-scoped Task/Checkpoint persistence.
-- Mirrors the Task tables and guards in qembed-sql's canonical clean schema.
-- The migration is also safe after a clean-schema install where object_goals
-- and object_tasks already exist.

CREATE TABLE IF NOT EXISTS object_goals (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    object_id UUID NOT NULL,
    description TEXT NOT NULL,
    priority SMALLINT NOT NULL,
    status TEXT NOT NULL,
    constraints JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, object_id, id),
    FOREIGN KEY (tenant_id, object_id) REFERENCES objects (tenant_id, object_id)
);

CREATE TABLE IF NOT EXISTS object_tasks (
    id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    object_id UUID NOT NULL,
    goal_id UUID,
    status TEXT NOT NULL,
    checkpoint JSONB,
    version BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    last_checkpoint_sequence BIGINT NOT NULL DEFAULT 0 CHECK (last_checkpoint_sequence >= 0),
    last_step_index INTEGER,
    lease_owner TEXT,
    lease_until TIMESTAMPTZ,
    fencing_token BIGINT NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    deadline TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, object_id, id),
    FOREIGN KEY (tenant_id, object_id) REFERENCES objects (tenant_id, object_id),
    FOREIGN KEY (tenant_id, object_id, goal_id)
        REFERENCES object_goals (tenant_id, object_id, id)
);

ALTER TABLE object_tasks
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS last_checkpoint_sequence BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS last_step_index INTEGER;

DO $constraints$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'object_tasks_status_check') THEN
        ALTER TABLE object_tasks ADD CONSTRAINT object_tasks_status_check
            CHECK (status IN ('Pending','Running','Waiting','Completed','Failed','Cancelled'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'object_tasks_version_check') THEN
        ALTER TABLE object_tasks ADD CONSTRAINT object_tasks_version_check CHECK (version >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'object_tasks_checkpoint_sequence_check') THEN
        ALTER TABLE object_tasks ADD CONSTRAINT object_tasks_checkpoint_sequence_check
            CHECK (last_checkpoint_sequence >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'object_tasks_checkpoint_cursor_check') THEN
        ALTER TABLE object_tasks ADD CONSTRAINT object_tasks_checkpoint_cursor_check
            CHECK ((last_checkpoint_sequence = 0 AND last_step_index IS NULL)
                OR (last_checkpoint_sequence > 0 AND last_step_index >= 0
                    AND last_checkpoint_sequence = last_step_index::BIGINT + 1));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conrelid = 'object_tasks'::regclass
                     AND conname IN ('object_tasks_tenant_object_id_key',
                                     'object_tasks_tenant_id_object_id_id_key')) THEN
        ALTER TABLE object_tasks ADD CONSTRAINT object_tasks_tenant_object_id_key
            UNIQUE (tenant_id, object_id, id);
    END IF;
END
$constraints$;

CREATE TABLE IF NOT EXISTS task_invocations (
    tenant_id UUID NOT NULL,
    object_id UUID NOT NULL,
    task_id UUID NOT NULL,
    invocation_id UUID NOT NULL,
    attached_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, object_id, task_id, invocation_id),
    FOREIGN KEY (tenant_id, object_id, task_id)
        REFERENCES object_tasks (tenant_id, object_id, id),
    FOREIGN KEY (tenant_id, object_id, invocation_id)
        REFERENCES object_invocations (tenant_id, object_id, id)
);

CREATE INDEX IF NOT EXISTS idx_task_invocations_invocation
    ON task_invocations (tenant_id, object_id, invocation_id);

CREATE TABLE IF NOT EXISTS task_checkpoints (
    tenant_id UUID NOT NULL,
    object_id UUID NOT NULL,
    task_id UUID NOT NULL,
    invocation_id UUID NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence > 0),
    step_index INTEGER NOT NULL CHECK (step_index >= 0),
    state JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, object_id, task_id, sequence),
    UNIQUE (tenant_id, object_id, task_id, step_index),
    FOREIGN KEY (tenant_id, object_id, task_id, invocation_id)
        REFERENCES task_invocations (tenant_id, object_id, task_id, invocation_id)
);

CREATE OR REPLACE FUNCTION object_tasks_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $object_tasks_guard$
DECLARE
    status_changed BOOLEAN;
    cursor_changed BOOLEAN;
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.status <> 'Pending' OR NEW.version <> 0
           OR NEW.last_checkpoint_sequence <> 0 OR NEW.last_step_index IS NOT NULL
           OR NEW.checkpoint IS NOT NULL THEN
            RAISE EXCEPTION 'new Task must start Pending with an empty checkpoint cursor'
                USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;

    IF (NEW.id, NEW.tenant_id, NEW.object_id, NEW.goal_id, NEW.created_at)
       IS DISTINCT FROM
       (OLD.id, OLD.tenant_id, OLD.object_id, OLD.goal_id, OLD.created_at) THEN
        RAISE EXCEPTION 'Task identity is immutable' USING ERRCODE = '55000';
    END IF;

    status_changed := NEW.status IS DISTINCT FROM OLD.status;
    cursor_changed := (NEW.last_checkpoint_sequence, NEW.last_step_index, NEW.checkpoint)
                      IS DISTINCT FROM
                      (OLD.last_checkpoint_sequence, OLD.last_step_index, OLD.checkpoint);

    IF status_changed AND NOT (
           (OLD.status = 'Pending' AND NEW.status IN ('Running','Failed','Cancelled'))
        OR (OLD.status = 'Running' AND NEW.status IN ('Waiting','Completed','Failed','Cancelled'))
        OR (OLD.status = 'Waiting' AND NEW.status IN ('Running','Failed','Cancelled'))
    ) THEN
        RAISE EXCEPTION 'invalid Task transition: % -> %', OLD.status, NEW.status
            USING ERRCODE = '23514';
    END IF;

    IF cursor_changed THEN
        IF status_changed OR NEW.status <> 'Running'
           OR NEW.last_checkpoint_sequence <> OLD.last_checkpoint_sequence + 1
           OR NEW.last_step_index IS NULL
           OR NEW.last_step_index <> COALESCE(OLD.last_step_index + 1, 0)
           OR NEW.checkpoint IS NULL THEN
            RAISE EXCEPTION 'invalid Task checkpoint progression'
                USING ERRCODE = '23514';
        END IF;
    END IF;

    IF (status_changed OR cursor_changed OR NEW.version IS DISTINCT FROM OLD.version)
       AND NEW.version <> OLD.version + 1 THEN
        RAISE EXCEPTION 'Task optimistic version must advance exactly once'
            USING ERRCODE = '40001';
    END IF;

    RETURN NEW;
END
$object_tasks_guard$;

DROP TRIGGER IF EXISTS trg_object_tasks_guard ON object_tasks;
CREATE TRIGGER trg_object_tasks_guard
    BEFORE INSERT OR UPDATE ON object_tasks
    FOR EACH ROW EXECUTE FUNCTION object_tasks_guard();

CREATE OR REPLACE FUNCTION task_invocation_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $task_invocation_guard$
DECLARE
    task_status TEXT;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Task-Invocation attachments are append-only'
            USING ERRCODE = '55000';
    END IF;
    SELECT status INTO task_status
      FROM object_tasks
     WHERE tenant_id = NEW.tenant_id AND object_id = NEW.object_id AND id = NEW.task_id
     FOR UPDATE;
    IF NOT FOUND OR task_status IN ('Completed','Failed','Cancelled') THEN
        RAISE EXCEPTION 'Task is missing or terminal; Invocation cannot be attached'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END
$task_invocation_guard$;

DROP TRIGGER IF EXISTS trg_task_invocations_guard ON task_invocations;
CREATE TRIGGER trg_task_invocations_guard
    BEFORE INSERT OR UPDATE OR DELETE ON task_invocations
    FOR EACH ROW EXECUTE FUNCTION task_invocation_guard();

CREATE OR REPLACE FUNCTION task_checkpoint_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $task_checkpoint_guard$
DECLARE
    task_status TEXT;
    task_sequence BIGINT;
    task_step INTEGER;
    task_state JSONB;
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Task checkpoints are immutable'
            USING ERRCODE = '55000';
    END IF;
    SELECT status, last_checkpoint_sequence, last_step_index, checkpoint
      INTO task_status, task_sequence, task_step, task_state
      FROM object_tasks
     WHERE tenant_id = NEW.tenant_id AND object_id = NEW.object_id AND id = NEW.task_id
     FOR UPDATE;
    IF NOT FOUND OR task_status <> 'Running'
       OR task_sequence <> NEW.sequence OR task_step <> NEW.step_index
       OR task_state IS DISTINCT FROM NEW.state
       OR NOT EXISTS (
           SELECT 1 FROM task_invocations ti
            WHERE ti.tenant_id = NEW.tenant_id AND ti.object_id = NEW.object_id
              AND ti.task_id = NEW.task_id AND ti.invocation_id = NEW.invocation_id
       ) THEN
        RAISE EXCEPTION 'checkpoint does not match the current Task cursor or attached Invocation'
            USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END
$task_checkpoint_guard$;

DROP TRIGGER IF EXISTS trg_task_checkpoints_guard ON task_checkpoints;
CREATE TRIGGER trg_task_checkpoints_guard
    BEFORE INSERT OR UPDATE OR DELETE ON task_checkpoints
    FOR EACH ROW EXECUTE FUNCTION task_checkpoint_guard();

CREATE OR REPLACE FUNCTION task_checkpoint_projection_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, public AS $task_checkpoint_projection_guard$
BEGIN
    IF NEW.last_checkpoint_sequence IS DISTINCT FROM OLD.last_checkpoint_sequence
       AND NOT EXISTS (
           SELECT 1 FROM task_checkpoints cp
            WHERE cp.tenant_id=NEW.tenant_id AND cp.object_id=NEW.object_id
              AND cp.task_id=NEW.id AND cp.sequence=NEW.last_checkpoint_sequence
              AND cp.step_index=NEW.last_step_index AND cp.state=NEW.checkpoint
       ) THEN
        RAISE EXCEPTION 'Task checkpoint cursor has no matching immutable history row'
            USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END
$task_checkpoint_projection_guard$;

DROP TRIGGER IF EXISTS trg_task_checkpoint_projection_guard ON object_tasks;
CREATE CONSTRAINT TRIGGER trg_task_checkpoint_projection_guard
    AFTER UPDATE ON object_tasks
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION task_checkpoint_projection_guard();

ALTER TABLE object_goals ENABLE ROW LEVEL SECURITY;
ALTER TABLE object_goals FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON object_goals;
CREATE POLICY tenant_isolation ON object_goals TO qembed_runtime
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);
GRANT SELECT, INSERT, UPDATE ON object_goals TO qembed_runtime;

ALTER TABLE object_tasks ENABLE ROW LEVEL SECURITY;
ALTER TABLE object_tasks FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON object_tasks;
CREATE POLICY tenant_isolation ON object_tasks TO qembed_runtime
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);

ALTER TABLE task_invocations ENABLE ROW LEVEL SECURITY;
ALTER TABLE task_invocations FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON task_invocations;
CREATE POLICY tenant_isolation ON task_invocations TO qembed_runtime
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);

ALTER TABLE task_checkpoints ENABLE ROW LEVEL SECURITY;
ALTER TABLE task_checkpoints FORCE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS tenant_isolation ON task_checkpoints;
CREATE POLICY tenant_isolation ON task_checkpoints TO qembed_runtime
    USING (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.tenant_id', true), '')::uuid);

GRANT SELECT, INSERT, UPDATE ON object_tasks TO qembed_runtime;
GRANT SELECT, INSERT ON task_invocations, task_checkpoints TO qembed_runtime;
