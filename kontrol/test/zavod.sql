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
