-- Encoded bytes of the changes stored since the last complete event, including this event. Zero marks
-- a complete event, so every event that an earlier version stored keeps its meaning.
ALTER TABLE flektor_execution_events
    ADD COLUMN IF NOT EXISTS patched_bytes BIGINT NOT NULL DEFAULT 0 CHECK (patched_bytes >= 0);
