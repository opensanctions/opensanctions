import { sql } from "kysely";
import type { Kysely } from "kysely";
import { afterEach, beforeEach, expect, test } from "vitest";
import {
  connect,
  createDatabase,
  dropDatabase,
  migrate,
} from "../test/database.ts";
import { cloneGosplan } from "./clone.ts";
import { digest } from "./core/accounts.ts";

const GOSPLAN = `kontrol_test_clone_gosplan_${process.pid}`;
const KONTROL = `kontrol_test_clone_kontrol_${process.pid}`;
let gosplanUrl: string;
let kontrolUrl: string;

/** Run statements on a database and close it again, so that dropping it never cuts a connection. */
async function on<T>(
  url: string,
  run: (db: Kysely<any>) => Promise<T>,
): Promise<T> {
  const db = connect(url);
  try {
    return await run(db);
  } finally {
    await db.destroy();
  }
}

/** A gosplan database with two users and a merged pair of sources, and an empty database for kontrol. */
beforeEach(async () => {
  gosplanUrl = await createDatabase(GOSPLAN);
  kontrolUrl = await createDatabase(KONTROL);
  await on(gosplanUrl, async (gosplan) => {
    await migrate(gosplan, "0012_signed_in_at");
    await sql`
    INSERT INTO users (id, email, api_token) VALUES
      (1, 'system@gosplan', 'never-used'), (2, 'ada@example.org', 'adas-token'), (3, 'grace@example.org', 'graces-token');
    INSERT INTO sources (id, name, created_by, merged_into) VALUES (1, 'Merged away', 2, 2), (2, 'Survivor', 2, NULL);
    INSERT INTO datasets (name, title, deprecated, last_seen_at, source_id, linked_by) VALUES ('xx_list', 'XX List', false, now(), 2, 1);
    INSERT INTO issues (number, title, state, labels, github_created_at, github_updated_at, last_seen_at, source_id)
      VALUES (7, 'Add it', 'open', '{a,b}', now(), now(), now(), 2);
    INSERT INTO events (source_id, kind, actor, detail) VALUES (2, 'merged_in', 2, '{"source": {"id": 1, "name": "Merged away"}}');
  `.execute(gosplan);
  });
});

afterEach(async () => {
  await dropDatabase(GOSPLAN);
  await dropDatabase(KONTROL);
});

test("re-cloning replaces planning data", async () => {
  await cloneGosplan(gosplanUrl, kontrolUrl);

  await on(kontrolUrl, (kontrol) =>
    sql`
      UPDATE account SET roles = '{data-viewer,admin}', secret = ${sql.lit(digest("adas-new-secret"))} WHERE email = 'ada@example.org';
      INSERT INTO account (kind, name, email, roles, secret) VALUES
        ('job', 'crawler', NULL, '{data-viewer,review-editor}', ${sql.lit(digest("crawler-secret"))}),
        ('user', 'new@example.org', 'new@example.org', '{data-viewer}', NULL);
      INSERT INTO plan_source (name, created_by) VALUES ('Made in kontrol before the switch', 2);
    `.execute(kontrol),
  );
  await on(gosplanUrl, (gosplan) =>
    sql`
      INSERT INTO users (id, email, api_token) VALUES (4, 'late@example.org', 'lates-token');
      INSERT INTO sources (id, name, created_by) VALUES (3, 'Added in gosplan since', 4);
    `.execute(gosplan),
  );

  await expect(cloneGosplan(gosplanUrl, kontrolUrl)).rejects.toThrow(
    /--replace/,
  );
  const result = await cloneGosplan(gosplanUrl, kontrolUrl, { replace: true });

  await on(kontrolUrl, async (kontrol) => {
    const sources = await sql<{
      name: string;
    }>`SELECT name FROM plan_source ORDER BY id`.execute(kontrol);
    const accounts = await sql<{
      name: string;
      roles: string[];
      secret: string | null;
    }>`
      SELECT name, roles, secret FROM account ORDER BY name
    `.execute(kontrol);
    const next = await sql<{ id: number }>`
      INSERT INTO plan_source (name, created_by) VALUES ('After', 2) RETURNING id
    `.execute(kontrol);
    const detail = await sql<{ detail: unknown; labels: string[] }>`
      SELECT e.detail, i.labels FROM plan_event e, plan_issue i WHERE e.kind = 'merged_in'
    `.execute(kontrol);

    expect(result).toMatchObject({
      copied: { users: 4, sources: 3, datasets: 1, events: 1 },
      carried: 5,
    });
    expect(sources.rows.map((s) => s.name)).toEqual([
      "Merged away",
      "Survivor",
      "Added in gosplan since",
    ]);
    // the accounts kontrol had keep their roles and secrets
    expect(accounts.rows).toEqual([
      {
        name: "ada@example.org",
        roles: ["data-viewer", "admin"],
        secret: digest("adas-new-secret"),
      },
      {
        name: "crawler",
        roles: ["data-viewer", "review-editor"],
        secret: digest("crawler-secret"),
      },
      {
        name: "grace@example.org",
        roles: ["plan-viewer", "data-viewer", "plan-editor"],
        secret: digest("graces-token"),
      },
      {
        name: "late@example.org",
        roles: ["plan-viewer", "data-viewer", "plan-editor"],
        secret: digest("lates-token"),
      },
      { name: "new@example.org", roles: ["data-viewer"], secret: null },
      { name: "sync", roles: ["plan-editor"], secret: null },
    ]);
    expect(next.rows[0].id).toBe(4);
    expect(detail.rows[0]).toEqual({
      detail: { source: { id: 1, name: "Merged away" } },
      labels: ["a", "b"],
    });
  });
});
