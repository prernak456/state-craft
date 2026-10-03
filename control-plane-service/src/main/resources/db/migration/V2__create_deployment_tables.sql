CREATE TABLE deployment (
    id                  UUID PRIMARY KEY,
    service_id          VARCHAR(255) NOT NULL,
    state               VARCHAR(50) NOT NULL,
    last_fencing_token  BIGINT NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Only one non-terminal deployment per service at a time. A second concurrent "start" for the same
-- service fails this constraint instead of racing in application code.
CREATE UNIQUE INDEX uq_deployment_active_per_service
    ON deployment (service_id)
    WHERE state NOT IN ('COMPLETE', 'ROLLED_BACK');

CREATE TABLE deployment_transition (
    id             BIGSERIAL PRIMARY KEY,
    deployment_id  UUID NOT NULL REFERENCES deployment (id),
    from_state     VARCHAR(50),
    to_state       VARCHAR(50) NOT NULL,
    fencing_token  BIGINT NOT NULL,
    reason         VARCHAR(255),
    occurred_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_deployment_transition_deployment_id ON deployment_transition (deployment_id);
