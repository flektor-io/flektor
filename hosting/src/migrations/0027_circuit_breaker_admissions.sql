CREATE TABLE flektor_circuit_breaker_admissions (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL CHECK (fingerprint ~ '^sha256:[0-9a-f]{64}$'),
    allowed BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (execution_id, run_id, invocation_id),
    FOREIGN KEY (execution_id, run_id)
        REFERENCES flektor_executions (execution_id, run_id) ON DELETE CASCADE
);
