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
