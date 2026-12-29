-- The tables of 7e11945 (December 2026) with jobs in them, as pg_dump wrote them. The prefix is legacy_.







CREATE TABLE legacy_child (
    parent_queue text NOT NULL,
    parent_id text NOT NULL,
    "position" integer NOT NULL,
    queue text NOT NULL,
    id text NOT NULL,
    on_failure text NOT NULL,
    state text NOT NULL,
    value text
);



CREATE TABLE legacy_deduplication (
    queue text NOT NULL,
    id text NOT NULL,
    job_id text NOT NULL,
    mode text NOT NULL,
    expires_at bigint,
    next text
);



CREATE TABLE legacy_event (
    id bigint NOT NULL,
    queue text NOT NULL,
    xid xid8 DEFAULT pg_current_xact_id() NOT NULL,
    type text NOT NULL,
    job_id text,
    detail text,
    at bigint NOT NULL
);



CREATE SEQUENCE legacy_event_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;



ALTER SEQUENCE legacy_event_id_seq OWNED BY legacy_event.id;



CREATE TABLE legacy_job (
    queue text NOT NULL,
    id text NOT NULL,
    state text NOT NULL,
    data text NOT NULL,
    options text NOT NULL,
    priority integer NOT NULL,
    sequence bigint NOT NULL,
    attempts_made integer DEFAULT 0 NOT NULL,
    attempts_started integer DEFAULT 0 NOT NULL,
    stalled_count integer DEFAULT 0 NOT NULL,
    created_at bigint NOT NULL,
    process_at bigint,
    processed_at bigint,
    finished_at bigint,
    finish_sequence bigint,
    result text,
    failed_reason text,
    progress text,
    trace_context text,
    lock_token text,
    lock_expires_at bigint,
    deduplication_id text,
    parent_queue text,
    parent_id text,
    child_position integer,
    child_count integer DEFAULT 0 NOT NULL,
    pending_children integer DEFAULT 0 NOT NULL,
    failed_children integer DEFAULT 0 NOT NULL,
    release_delay bigint DEFAULT 0 NOT NULL
);



CREATE TABLE legacy_queue (
    name text NOT NULL,
    is_paused boolean DEFAULT false NOT NULL,
    limiter_window_ends_at bigint DEFAULT 0 NOT NULL,
    limiter_count integer DEFAULT 0 NOT NULL,
    next_stalled_sweep_at bigint DEFAULT 0 NOT NULL
);



CREATE SEQUENCE legacy_sequence
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;



CREATE TABLE legacy_state (
    queue text NOT NULL,
    grp text NOT NULL,
    key text NOT NULL,
    value text NOT NULL,
    version bigint NOT NULL,
    sequence bigint DEFAULT 0 NOT NULL
);



ALTER TABLE ONLY legacy_event ALTER COLUMN id SET DEFAULT nextval('legacy_event_id_seq'::regclass);



INSERT INTO legacy_child VALUES ('legacy', 'parent', 0, 'legacy', 'child', 'fail', 'pending', NULL);
INSERT INTO legacy_child VALUES ('legacy', 'parent', 1, 'legacy', 'optional', 'ignore', 'pending', NULL);



INSERT INTO legacy_deduplication VALUES ('legacy', 'key', 'held', 'keep-last', NULL, '{"id":"next","data":"{\"id\":\"next\"}","options":{"attempts":3,"backoff":{"type":"fixed","delay":10},"removeOnComplete":false,"removeOnFail":{"count":5}},"priority":0,"delayMs":0,"deduplication":{"id":"key","mode":"keep-last"}}');






INSERT INTO legacy_job VALUES ('legacy', 'active', 'active', '{"id":"active"}', '{"attempts":3,"backoff":{"type":"fixed","delay":10},"removeOnComplete":false,"removeOnFail":false}', 0, 16, 0, 1, 0, 1798506361322, NULL, 1798506361333, NULL, NULL, NULL, NULL, NULL, NULL, 't', 1798506362333, NULL, NULL, NULL, NULL, 0, 0, 0, 0);
INSERT INTO legacy_job VALUES ('legacy', 'held', 'active', '{"id":"held"}', '{"attempts":3,"backoff":{"type":"fixed","delay":10},"removeOnComplete":false,"removeOnFail":false}', 0, 17, 0, 1, 0, 1798506361323, NULL, 1798506361333, NULL, NULL, NULL, NULL, NULL, NULL, 't', 1798506362333, 'key', NULL, NULL, NULL, 0, 0, 0, 0);
INSERT INTO legacy_job VALUES ('legacy', 'completed', 'completed', '{"id":"completed"}', '{"attempts":3,"backoff":{"type":"fixed","delay":10},"removeOnComplete":false,"removeOnFail":false}', 0, 14, 1, 1, 0, 1798506361319, NULL, 1798506361333, 1798506361338, 18, '"done"', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, 0, 0);
INSERT INTO legacy_job VALUES ('legacy', 'failed', 'failed', '{"id":"failed"}', '{"attempts":3,"backoff":{"type":"fixed","delay":10},"removeOnComplete":false,"removeOnFail":false}', 0, 15, 1, 1, 0, 1798506361321, NULL, 1798506361333, 1798506361340, 19, NULL, 'boom', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, 0, 0);
INSERT INTO legacy_job VALUES ('legacy', 'delayed', 'delayed', '{"id":"delayed"}', '{"attempts":3,"backoff":{"type":"fixed","delay":10},"removeOnComplete":false,"removeOnFail":false}', 0, 23, 0, 0, 0, 1798506361346, 1798506421346, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, 0, 0);
INSERT INTO legacy_job VALUES ('legacy', 'plain', 'waiting', '{"id":"plain"}', '{"attempts":3,"backoff":{"type":"fixed","delay":10},"removeOnComplete":false,"removeOnFail":false}', 0, 20, 0, 0, 0, 1798506361346, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, 0, 0);
INSERT INTO legacy_job VALUES ('legacy', 'removed-on-fail', 'waiting', '{"id":"removed-on-fail"}', '{"attempts":3,"backoff":{"type":"fixed","delay":10},"removeOnComplete":false,"removeOnFail":true}', 0, 22, 0, 0, 0, 1798506361346, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, 0, 0);
INSERT INTO legacy_job VALUES ('legacy', 'rich', 'waiting', '{"id":"rich"}', '{"attempts":5,"backoff":{"type":"exponential","delay":100,"maxDelay":5000,"jitter":0.5},"removeOnComplete":{"age":60000,"count":10},"removeOnFail":{"age":60000}}', 7, 21, 0, 0, 0, 1798506361346, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01', NULL, NULL, NULL, NULL, NULL, NULL, 0, 0, 0, 0);
INSERT INTO legacy_job VALUES ('legacy', 'child', 'waiting', '{"id":"child"}', '{"attempts":3,"backoff":{"type":"fixed","delay":10},"removeOnComplete":false,"removeOnFail":false}', 0, 25, 0, 0, 0, 1798506361348, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'legacy', 'parent', 0, 0, 0, 0, 0);
INSERT INTO legacy_job VALUES ('legacy', 'optional', 'waiting', '{"id":"optional"}', '{"attempts":3,"backoff":{"type":"fixed","delay":10},"removeOnComplete":false,"removeOnFail":false}', 0, 26, 0, 0, 0, 1798506361348, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'legacy', 'parent', 1, 0, 0, 0, 0);
INSERT INTO legacy_job VALUES ('legacy', 'parent', 'waiting-children', '{"id":"parent"}', '{"attempts":3,"backoff":{"type":"fixed","delay":10},"removeOnComplete":false,"removeOnFail":false}', 0, 24, 0, 0, 0, 1798506361348, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2, 2, 0, 0);









SELECT pg_catalog.setval('legacy_event_id_seq', 34, true);



SELECT pg_catalog.setval('legacy_sequence', 26, true);



ALTER TABLE ONLY legacy_child
    ADD CONSTRAINT legacy_child_pkey PRIMARY KEY (parent_queue, parent_id, "position");



ALTER TABLE ONLY legacy_deduplication
    ADD CONSTRAINT legacy_deduplication_pkey PRIMARY KEY (queue, id);



ALTER TABLE ONLY legacy_event
    ADD CONSTRAINT legacy_event_pkey PRIMARY KEY (id);



ALTER TABLE ONLY legacy_job
    ADD CONSTRAINT legacy_job_pkey PRIMARY KEY (queue, id);



ALTER TABLE ONLY legacy_queue
    ADD CONSTRAINT legacy_queue_pkey PRIMARY KEY (name);



ALTER TABLE ONLY legacy_state
    ADD CONSTRAINT legacy_state_pkey PRIMARY KEY (queue, grp, key);



CREATE INDEX legacy_deduplication_expiry ON legacy_deduplication USING btree (queue, expires_at) WHERE (expires_at IS NOT NULL);



CREATE INDEX legacy_event_read ON legacy_event USING btree (queue, xid, id);



CREATE INDEX legacy_event_trim ON legacy_event USING btree (queue, id);



CREATE INDEX legacy_job_active ON legacy_job USING btree (queue, lock_expires_at) WHERE (state = 'active'::text);



CREATE INDEX legacy_job_delayed ON legacy_job USING btree (queue, process_at) WHERE (state = 'delayed'::text);



CREATE INDEX legacy_job_finished ON legacy_job USING btree (queue, state, finish_sequence) WHERE (state = ANY (ARRAY['completed'::text, 'failed'::text]));



CREATE INDEX legacy_job_waiting ON legacy_job USING btree (queue, priority, sequence) WHERE (state = 'waiting'::text);



CREATE INDEX legacy_job_waiting_children ON legacy_job USING btree (queue, priority, sequence) WHERE (state = 'waiting-children'::text);



CREATE INDEX legacy_state_list ON legacy_state USING btree (queue, key, sequence, grp);



