-- The tables of zavod's database that kontrol uses, as `pg_dump -s` of a migrated zavod database gives them.
-- zavod's migrations own this schema; this copy only lets the tests run without zavod.
CREATE TABLE "position" (
    id integer NOT NULL,
    entity_id character varying(255) NOT NULL,
    caption character varying(65535) NOT NULL,
    countries json NOT NULL,
    subnational_areas json,
    is_pep boolean,
    topics json NOT NULL,
    dataset character varying(65535) NOT NULL,
    created_at timestamp without time zone NOT NULL,
    modified_at timestamp without time zone,
    modified_by character varying(255),
    deleted_at timestamp without time zone,
    last_seen timestamp without time zone
);
CREATE SEQUENCE position_id_seq AS integer START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1;
ALTER SEQUENCE position_id_seq OWNED BY "position".id;
ALTER TABLE ONLY "position" ALTER COLUMN id SET DEFAULT nextval('position_id_seq'::regclass);
ALTER TABLE ONLY "position" ADD CONSTRAINT position_pkey PRIMARY KEY (id);
CREATE INDEX ix_position_deleted_at ON "position" USING btree (deleted_at);
CREATE INDEX ix_position_entity_id ON "position" USING btree (entity_id);
CREATE TABLE review (
    id integer NOT NULL,
    key character varying(255) NOT NULL,
    dataset character varying(255) NOT NULL,
    extraction_schema json NOT NULL,
    source_value character varying(1048576),
    source_mime_type character varying(65535),
    source_label character varying(65535),
    source_url character varying(65535),
    accepted boolean NOT NULL,
    crawler_version integer NOT NULL,
    original_extraction json NOT NULL,
    origin character varying(65535) NOT NULL,
    extracted_data json NOT NULL,
    last_seen_version character varying(255) NOT NULL,
    modified_at timestamp without time zone NOT NULL,
    modified_by character varying(255) NOT NULL,
    deleted_at timestamp without time zone
);
CREATE SEQUENCE review_id_seq AS integer START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1;
ALTER SEQUENCE review_id_seq OWNED BY review.id;
ALTER TABLE ONLY review ALTER COLUMN id SET DEFAULT nextval('review_id_seq'::regclass);
ALTER TABLE ONLY review ADD CONSTRAINT review_pkey PRIMARY KEY (id);
CREATE INDEX ix_review_accepted ON review USING btree (accepted);
CREATE INDEX ix_review_dataset ON review USING btree (dataset);
CREATE INDEX ix_review_deleted_at ON review USING btree (deleted_at);
CREATE INDEX ix_review_key ON review USING btree (key);
CREATE UNIQUE INDEX ix_review_key_dataset_unique_not_deleted ON review USING btree (key, dataset) WHERE (deleted_at IS NULL);
CREATE INDEX ix_review_last_seen_version ON review USING btree (last_seen_version);
CREATE TABLE review_entity (
    dataset character varying(255) NOT NULL,
    review_key character varying(255) NOT NULL,
    entity_id character varying(255) NOT NULL,
    last_seen_version character varying(255) NOT NULL
);
CREATE INDEX ix_review_entity_dataset ON review_entity USING btree (dataset);
CREATE INDEX ix_review_entity_last_seen_version ON review_entity USING btree (last_seen_version);
CREATE INDEX ix_review_entity_review_key ON review_entity USING btree (review_key);
CREATE UNIQUE INDEX ix_review_entity_unique_review_key_entity_id_dataset ON review_entity USING btree (review_key, entity_id, dataset);
-- nomenklatura's tables, which no migration of zavod's creates: as its `Resolver` and `make_statement_table` do.
CREATE TABLE resolver (
    id integer NOT NULL,
    target character varying(512),
    source character varying(512),
    judgement character varying(14) NOT NULL,
    score double precision,
    "user" character varying(512) NOT NULL,
    created_at character varying(28),
    deleted_at character varying(28)
);
CREATE SEQUENCE resolver_id_seq AS integer START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1;
ALTER SEQUENCE resolver_id_seq OWNED BY resolver.id;
ALTER TABLE ONLY resolver ALTER COLUMN id SET DEFAULT nextval('resolver_id_seq'::regclass);
ALTER TABLE ONLY resolver ADD CONSTRAINT resolver_pkey PRIMARY KEY (id);
CREATE INDEX ix_resolver_created_at ON resolver USING btree (created_at);
CREATE INDEX ix_resolver_deleted_at ON resolver USING btree (deleted_at);
CREATE INDEX ix_resolver_source ON resolver USING btree (source);
CREATE INDEX ix_resolver_target ON resolver USING btree (target);
CREATE INDEX resolver_judgement_score ON resolver USING btree (judgement, score);
CREATE UNIQUE INDEX resolver_source_target_uniq ON resolver USING btree (source, target) WHERE (deleted_at IS NULL);
CREATE TABLE statement (
    id character varying(255) NOT NULL,
    entity_id character varying(255) NOT NULL,
    canonical_id character varying(255) NOT NULL,
    prop character varying(255) NOT NULL,
    prop_type character varying(255) NOT NULL,
    schema character varying(255) NOT NULL,
    value character varying(65535) NOT NULL,
    original_value character varying(65535),
    dataset character varying(255),
    origin character varying(255),
    lang character varying(255),
    external boolean NOT NULL,
    first_seen timestamp without time zone,
    last_seen timestamp without time zone
);
ALTER TABLE ONLY statement ADD CONSTRAINT statement_pkey PRIMARY KEY (id);
CREATE INDEX ix_statement_canonical_id ON statement USING btree (canonical_id);
CREATE INDEX ix_statement_dataset ON statement USING btree (dataset);
CREATE INDEX ix_statement_entity_id ON statement USING btree (entity_id);
CREATE INDEX ix_statement_origin ON statement USING btree (origin);
CREATE INDEX ix_statement_prop ON statement USING btree (prop);
CREATE INDEX ix_statement_prop_type ON statement USING btree (prop_type);
CREATE INDEX ix_statement_schema ON statement USING btree (schema);
CREATE INDEX ix_statement_value_entity ON statement USING btree (value) WHERE ((prop_type)::text = 'entity'::text);
