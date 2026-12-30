-- VoxRelay AI — Operational PostgreSQL Schema (CP2 / D21)
-- Enforces: H02 (reciprocal deferred 1:1 visits/final_schedule + state mapping),
--           H03 (single active waitlist/customer/day, customer exclusion, offer-token binding),
--           H04 (mutation_idempotency_records durable ledger + single-consumption escalations),
--           M01 (finite half-open single-day 08:00-20:00 Asia/Kolkata ranges),
--           M02 (composite visit_id+customer_id foreign keys),
--           ADR-009 (1-hour mock visit duration, 15-minute offer expires_at, unique active slot offer).

-- 1. Core Table: customers
CREATE TABLE customers (
    customer_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    full_name TEXT NOT NULL,
    phone_e164 TEXT NOT NULL UNIQUE,
    preferred_language TEXT NOT NULL DEFAULT 'en' CHECK (preferred_language IN ('en', 'hi', 'hinglish')),
    do_not_call BOOLEAN NOT NULL DEFAULT FALSE,
    do_not_call_at TIMESTAMPTZ,
    do_not_call_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_dnc_timestamp CHECK (do_not_call = FALSE OR do_not_call_at IS NOT NULL)
);

-- 2. Core Table: technicians
CREATE TABLE technicians (
    technician_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    full_name TEXT NOT NULL,
    specialization TEXT NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Core Table: visits (authoritative visit lifecycle; bidirectional 1:1 with final_schedule)
CREATE TABLE visits (
    visit_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id UUID NOT NULL REFERENCES customers(customer_id) ON DELETE RESTRICT,
    technician_id UUID NOT NULL REFERENCES technicians(technician_id) ON DELETE RESTRICT,
    service_date DATE NOT NULL CHECK (isfinite(service_date)),
    slot_range TSTZRANGE NOT NULL CHECK (
        NOT isempty(slot_range)
        AND NOT lower_inf(slot_range)
        AND NOT upper_inf(slot_range)
        AND isfinite(lower(slot_range))
        AND isfinite(upper(slot_range))
        AND lower(slot_range) < upper(slot_range)
        AND lower_inc(slot_range)
        AND NOT upper_inc(slot_range)
        AND (lower(slot_range) AT TIME ZONE 'Asia/Kolkata') >= (service_date + time '08:00')
        AND (upper(slot_range) AT TIME ZONE 'Asia/Kolkata') <= (service_date + time '20:00')
        AND (upper(slot_range) - lower(slot_range)) = interval '1 hour'
    ),
    booking_status TEXT NOT NULL CHECK (booking_status IN (
        'pending_confirmation', 'unconfirmed_no_answer', 'contradiction_hold',
        'clarification_pending', 'escalated_human', 'dnc_hold',
        'confirmed_dispatchable', 'rescheduled_dispatchable',
        'waitlist_promoted_dispatchable', 'cancelled'
    )),
    appliance_type TEXT NOT NULL,
    appliance_problem TEXT,
    address_landmark TEXT,
    correlation_id UUID NOT NULL,
    version INT NOT NULL DEFAULT 1 CHECK (version > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_visits_visit_customer UNIQUE (visit_id, customer_id),
    CONSTRAINT uq_visits_schedule_sync UNIQUE (
        visit_id, customer_id, technician_id, service_date, slot_range, booking_status
    )
);

-- 4. Core Table: waiting_list (offer-bound acceptance, single active entry/customer/day, composite promoted-visit FK)
CREATE TABLE waiting_list (
    waitlist_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id UUID NOT NULL REFERENCES customers(customer_id) ON DELETE RESTRICT,
    service_date DATE NOT NULL CHECK (isfinite(service_date)),
    preferred_slot_range TSTZRANGE NOT NULL CHECK (
        NOT isempty(preferred_slot_range)
        AND NOT lower_inf(preferred_slot_range)
        AND NOT upper_inf(preferred_slot_range)
        AND isfinite(lower(preferred_slot_range))
        AND isfinite(upper(preferred_slot_range))
        AND lower(preferred_slot_range) < upper(preferred_slot_range)
        AND lower_inc(preferred_slot_range)
        AND NOT upper_inc(preferred_slot_range)
        AND (lower(preferred_slot_range) AT TIME ZONE 'Asia/Kolkata') >= (service_date + time '08:00')
        AND (upper(preferred_slot_range) AT TIME ZONE 'Asia/Kolkata') <= (service_date + time '20:00')
    ),
    appliance_type TEXT NOT NULL,
    appliance_problem TEXT,
    address_landmark TEXT,
    priority_rank INT NOT NULL CHECK (priority_rank > 0),
    status TEXT NOT NULL DEFAULT 'waiting' CHECK (
        status IN ('waiting', 'offered', 'accepted_promoted', 'declined', 'expired')
    ),
    offered_technician_id UUID REFERENCES technicians(technician_id) ON DELETE RESTRICT,
    offered_slot_range TSTZRANGE CHECK (
        offered_slot_range IS NULL OR (
            NOT isempty(offered_slot_range)
            AND NOT lower_inf(offered_slot_range)
            AND NOT upper_inf(offered_slot_range)
            AND isfinite(lower(offered_slot_range))
            AND isfinite(upper(offered_slot_range))
            AND lower(offered_slot_range) < upper(offered_slot_range)
            AND lower_inc(offered_slot_range)
            AND NOT upper_inc(offered_slot_range)
            AND (lower(offered_slot_range) AT TIME ZONE 'Asia/Kolkata') >= (service_date + time '08:00')
            AND (upper(offered_slot_range) AT TIME ZONE 'Asia/Kolkata') <= (service_date + time '20:00')
            AND (upper(offered_slot_range) - lower(offered_slot_range)) = interval '1 hour'
        )
    ),
    offered_from_visit_id UUID REFERENCES visits(visit_id) ON DELETE RESTRICT,
    offer_token UUID UNIQUE,
    expires_at TIMESTAMPTZ,
    accepted_offer_token UUID,
    mock_customer_accepted BOOLEAN NOT NULL DEFAULT FALSE,
    mock_accepted_at TIMESTAMPTZ,
    promoted_visit_id UUID UNIQUE,
    promotion_idempotency_key TEXT UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_waitlist_promoted_visit_customer FOREIGN KEY (promoted_visit_id, customer_id)
        REFERENCES visits(visit_id, customer_id) ON DELETE RESTRICT,
    CONSTRAINT chk_only_promoted_has_visit CHECK (
        status = 'accepted_promoted' OR (
            promoted_visit_id IS NULL
            AND promotion_idempotency_key IS NULL
        )
    ),
    CONSTRAINT chk_non_promoted_unaccepted CHECK (
        status = 'accepted_promoted' OR (
            mock_customer_accepted IS FALSE
            AND accepted_offer_token IS NULL
            AND mock_accepted_at IS NULL
        )
    ),
    CONSTRAINT chk_promoted_distinct_from_source CHECK (
        promoted_visit_id IS NULL OR promoted_visit_id <> offered_from_visit_id
    ),
    CONSTRAINT chk_declined_not_accepted CHECK (
        status <> 'declined' OR (
            mock_customer_accepted = FALSE
            AND accepted_offer_token IS NULL
            AND mock_accepted_at IS NULL
        )
    ),
    CONSTRAINT chk_waiting_clears_offer CHECK (
        status <> 'waiting' OR (
            offered_technician_id IS NULL
            AND offered_slot_range IS NULL
            AND offered_from_visit_id IS NULL
            AND offer_token IS NULL
            AND expires_at IS NULL
            AND accepted_offer_token IS NULL
            AND mock_customer_accepted = FALSE
            AND mock_accepted_at IS NULL
            AND promoted_visit_id IS NULL
            AND promotion_idempotency_key IS NULL
        )
    ),
    CONSTRAINT chk_offered_has_slot CHECK (
        status <> 'offered' OR (
            offered_technician_id IS NOT NULL
            AND offered_slot_range IS NOT NULL
            AND offered_from_visit_id IS NOT NULL
            AND offer_token IS NOT NULL
            AND expires_at IS NOT NULL
        )
    ),
    CONSTRAINT chk_acceptance_matches_offer CHECK (
        mock_customer_accepted = FALSE OR (
            offer_token IS NOT NULL
            AND accepted_offer_token IS NOT NULL
            AND accepted_offer_token = offer_token
            AND mock_accepted_at IS NOT NULL
        )
    ),
    CONSTRAINT chk_promoted_requires_acceptance CHECK (
        status <> 'accepted_promoted' OR (
            offered_technician_id IS NOT NULL
            AND offered_slot_range IS NOT NULL
            AND offered_from_visit_id IS NOT NULL
            AND offer_token IS NOT NULL
            AND expires_at IS NOT NULL
            AND accepted_offer_token IS NOT NULL
            AND accepted_offer_token = offer_token
            AND mock_customer_accepted = TRUE
            AND mock_accepted_at IS NOT NULL
            AND promoted_visit_id IS NOT NULL
            AND promotion_idempotency_key IS NOT NULL
        )
    )
);

CREATE UNIQUE INDEX uq_waiting_list_active_customer_day
    ON waiting_list (customer_id, service_date)
    WHERE status IN ('waiting', 'offered');

CREATE UNIQUE INDEX uq_active_slot_offer
    ON waiting_list (offered_technician_id, offered_slot_range)
    WHERE status = 'offered';

CREATE INDEX ix_queue_order
    ON waiting_list (service_date, status, priority_rank, created_at, waitlist_id);

-- 5. Core Table: call_responses (append-only log; composite visit-customer FK prevents misassociation)
CREATE TABLE call_responses (
    response_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    call_id UUID NOT NULL,
    visit_id UUID NOT NULL,
    customer_id UUID NOT NULL,
    raw_keypad TEXT,
    outcome TEXT NOT NULL CHECK (outcome IN (
        'confirmed_key_1', 'cancelled_key_2', 'reschedule_key_3',
        'invalid_keypad', 'no_answer', 'suppressed_dnc'
    )),
    reply_message TEXT NOT NULL,
    correlation_id UUID NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_call_responses_visit_customer FOREIGN KEY (visit_id, customer_id)
        REFERENCES visits(visit_id, customer_id) ON DELETE RESTRICT
);

CREATE INDEX ix_call_correlation ON call_responses (correlation_id, created_at);

-- 6. Core Table: final_schedule (DB-enforced non-overlapping technician & customer slots; bidirectional 1:1 synced with visits)
CREATE TABLE final_schedule (
    schedule_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    visit_id UUID NOT NULL UNIQUE,
    customer_id UUID NOT NULL,
    technician_id UUID NOT NULL REFERENCES technicians(technician_id) ON DELETE RESTRICT,
    service_date DATE NOT NULL CHECK (isfinite(service_date)),
    slot_range TSTZRANGE NOT NULL CHECK (
        NOT isempty(slot_range)
        AND NOT lower_inf(slot_range)
        AND NOT upper_inf(slot_range)
        AND isfinite(lower(slot_range))
        AND isfinite(upper(slot_range))
        AND lower(slot_range) < upper(slot_range)
        AND lower_inc(slot_range)
        AND NOT upper_inc(slot_range)
        AND (lower(slot_range) AT TIME ZONE 'Asia/Kolkata') >= (service_date + time '08:00')
        AND (upper(slot_range) AT TIME ZONE 'Asia/Kolkata') <= (service_date + time '20:00')
        AND (upper(slot_range) - lower(slot_range)) = interval '1 hour'
    ),
    booking_status TEXT NOT NULL,
    slot_state TEXT NOT NULL CHECK (slot_state IN ('reserved', 'dispatchable', 'released')),
    is_dispatchable BOOLEAN NOT NULL DEFAULT FALSE,
    decision_reason TEXT NOT NULL CHECK (
        btrim(decision_reason) <> '' AND decision_reason !~ E'[\\r\\n]'
    ),
    correlation_id UUID NOT NULL,
    last_idempotency_key TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_final_schedule_visit_sync FOREIGN KEY (
        visit_id, customer_id, technician_id, service_date, slot_range, booking_status
    ) REFERENCES visits(
        visit_id, customer_id, technician_id, service_date, slot_range, booking_status
    ) DEFERRABLE INITIALLY DEFERRED,
    CONSTRAINT chk_status_slot_state_mapping CHECK (
        (
            booking_status IN ('confirmed_dispatchable', 'rescheduled_dispatchable', 'waitlist_promoted_dispatchable')
            AND slot_state = 'dispatchable' AND is_dispatchable = TRUE
        ) OR (
            booking_status = 'cancelled'
            AND slot_state = 'released' AND is_dispatchable = FALSE
        ) OR (
            booking_status IN (
                'pending_confirmation', 'unconfirmed_no_answer', 'contradiction_hold',
                'clarification_pending', 'escalated_human', 'dnc_hold'
            )
            AND slot_state = 'reserved' AND is_dispatchable = FALSE
        )
    ),
    CONSTRAINT excl_no_technician_double_booking EXCLUDE USING gist (
        technician_id WITH =,
        slot_range WITH &&
    ) WHERE (slot_state IN ('reserved', 'dispatchable')),
    CONSTRAINT excl_no_customer_double_booking EXCLUDE USING gist (
        customer_id WITH =,
        slot_range WITH &&
    ) WHERE (slot_state IN ('reserved', 'dispatchable'))
);

CREATE INDEX ix_schedule_day ON final_schedule (service_date, technician_id);

-- Reciprocal deferred FK guarantees no visit can commit without its paired final_schedule row (H02)
ALTER TABLE visits
    ADD CONSTRAINT fk_visits_requires_schedule
    FOREIGN KEY (visit_id) REFERENCES final_schedule(visit_id)
    DEFERRABLE INITIALLY DEFERRED;

-- 7. Justified Additional Table: human_escalations (stable IDs, composite FK, single-consumption resolution)
CREATE TABLE human_escalations (
    escalation_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    visit_id UUID NOT NULL,
    customer_id UUID NOT NULL,
    thread_id TEXT NOT NULL,
    reason_code TEXT NOT NULL CHECK (reason_code IN (
        'urgent_safety_hazard', 'contradictory_confirmation', 'ambiguous_time',
        'slot_full_no_alternative', 'unknown_price_or_faq', 'llm_failure', 'policy_conflict'
    )),
    priority TEXT NOT NULL CHECK (priority IN ('critical', 'high', 'normal')),
    summary TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'in_review', 'resolved', 'dismissed')),
    resolution_action TEXT,
    resolution_notes TEXT,
    resolved_at TIMESTAMPTZ,
    correlation_id UUID NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    resolution_idempotency_key TEXT UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT fk_human_escalations_visit_customer FOREIGN KEY (visit_id, customer_id)
        REFERENCES visits(visit_id, customer_id) ON DELETE RESTRICT,
    CONSTRAINT chk_terminal_resolution_fields CHECK (
        (
            status IN ('open', 'in_review')
            AND resolution_action IS NULL
            AND resolved_at IS NULL
            AND resolution_idempotency_key IS NULL
        ) OR (
            status IN ('resolved', 'dismissed')
            AND resolution_action IS NOT NULL
            AND resolved_at IS NOT NULL
            AND resolution_idempotency_key IS NOT NULL
        )
    )
);

CREATE INDEX ix_escalation_priority ON human_escalations (status, priority);

CREATE UNIQUE INDEX uq_live_escalation ON human_escalations (visit_id)
    WHERE status IN ('open', 'in_review');

-- 8. Justified Lightweight Idempotency Ledger: mutation_idempotency_records (H04 durable outcomes)
CREATE TABLE mutation_idempotency_records (
    operation_type TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    target_visit_id UUID REFERENCES visits(visit_id) ON DELETE RESTRICT,
    request_fingerprint TEXT NOT NULL,
    outcome_status TEXT NOT NULL,
    response_payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (operation_type, idempotency_key)
);
