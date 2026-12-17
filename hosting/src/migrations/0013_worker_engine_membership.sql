ALTER TABLE flektor_worker_placements
    ADD COLUMN engine_instance_id TEXT,
    ADD COLUMN engine_epoch BIGINT,
    ADD CONSTRAINT flektor_worker_placements_engine_membership_check
        CHECK (
            (engine_instance_id IS NULL AND engine_epoch IS NULL)
            OR (
                engine_instance_id IS NOT NULL
                AND engine_instance_id <> ''
                AND engine_epoch IS NOT NULL
                AND engine_epoch > 0
            )
        );

CREATE INDEX flektor_worker_placements_membership_idx
    ON flektor_worker_placements (engine_instance_id, engine_epoch, state, worker_id);
