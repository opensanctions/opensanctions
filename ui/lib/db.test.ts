import { getDb, getExtractionEntries, getExtractionEntry, getNextEntryKey, NewReview, updateExtractionEntry } from './db';


describe('updateExtractionEntry integration', () => {
  beforeEach(async () => {
    // Clean up the table and create if needed
    await (await getDb(false)).schema.dropTable('review').ifExists().execute();
    await (await getDb(false)).schema
      .createTable('review')
      .addColumn('id', 'serial', (col) => col.primaryKey())
      .addColumn('key', 'text')
      .addColumn('dataset', 'text')
      .addColumn('extraction_schema', 'json')
      .addColumn('source_value', 'text')
      .addColumn('source_mime_type', 'text')
      .addColumn('source_label', 'text')
      .addColumn('source_url', 'text')
      .addColumn('accepted', 'boolean')
      .addColumn('crawler_version', 'integer')
      .addColumn('original_extraction', 'json')
      .addColumn('origin', 'text')
      .addColumn('extracted_data', 'json')
      .addColumn('last_seen_version', 'text')
      .addColumn('modified_at', 'text')
      .addColumn('modified_by', 'text')
      .addColumn('deleted_at', 'text')
      .execute();
  });
  afterEach(async () => {
    await (await getDb(false)).schema.dropTable('review').ifExists().execute();
  });

  it('marks old row as deleted and inserts new row with updated values', async () => {
    const now = new Date().toISOString();
    const initial: NewReview = {
      key: 'k1',
      dataset: 'd1',
      extraction_schema: { foo: 'bar' },
      source_value: 'sv',
      source_mime_type: 'ct',
      source_label: 'lbl',
      source_url: 'url',
      accepted: false,
      original_extraction: { a: 1 },
      extracted_data: { b: 2 },
      last_seen_version: 'v1',
      modified_at: now,
      modified_by: 'zavod ui',
      deleted_at: null,
      crawler_version: 1,
    };
    // Insert initial row
    await (await getDb()).insertInto('review').values(initial).execute();

    // Call updateExtractionEntry
    const newAccepted = true;
    const newExtracted = { b: 99 };
    await updateExtractionEntry({
      dataset: 'd1',
      key: 'k1',
      crawlerVersion: 1,
      accepted: newAccepted,
      extractedData: newExtracted,
      modifiedBy: 'test@user.com',
    });

    // Check old row is marked as deleted
    const oldRows = await (await getDb()).selectFrom('review')
      .selectAll()
      .where('dataset', '=', 'd1')
      .where('key', '=', 'k1')
      .where('deleted_at', 'is not', null)
      .execute();
    expect(oldRows.length).toBe(1);
    expect(oldRows[0].accepted).toBe(false);
    expect(oldRows[0].extracted_data).toEqual({ b: 2 });

    // Check new row is inserted with updated values
    const newRows = await (await getDb()).selectFrom('review')
      .selectAll()
      .where('dataset', '=', 'd1')
      .where('key', '=', 'k1')
      .where('deleted_at', 'is', null)
      .execute();
    expect(newRows.length).toBe(1);
    expect(newRows[0].accepted).toBe(true);
    expect(newRows[0].extracted_data).toEqual(newExtracted);
    // All other fields should match initial (except modified_at/by, deleted_at)
    expect(newRows[0].dataset).toBe(initial.dataset);
    expect(newRows[0].key).toBe(initial.key);
    expect(newRows[0].extraction_schema).toEqual(initial.extraction_schema);
    expect(newRows[0].original_extraction).toEqual(initial.original_extraction);
    expect(newRows[0].source_value).toBe(initial.source_value);
    expect(newRows[0].source_mime_type).toBe(initial.source_mime_type);
    expect(newRows[0].source_label).toBe(initial.source_label);
    expect(newRows[0].source_url).toBe(initial.source_url);
    expect(newRows[0].last_seen_version).toBe(initial.last_seen_version);
    expect(newRows[0].deleted_at).toBeNull();
    expect(newRows[0].modified_by).toBe('test@user.com');
  });

  it('getNextEntryKey cycles through all unaccepted entries before repeating', async () => {
    const now = new Date().toISOString();
    const keys = ['k1', 'k2', 'k3', 'k4', 'k5', 'k6'];
    await (await getDb()).insertInto('review').values(keys.map((key) => ({
      key,
      dataset: 'd1',
      extraction_schema: {},
      source_value: 'sv',
      source_mime_type: 'ct',
      source_label: 'lbl',
      source_url: 'url',
      accepted: key === 'k6',
      original_extraction: {},
      extracted_data: {},
      last_seen_version: 'v1',
      modified_at: now,
      modified_by: 'zavod ui',
      deleted_at: null,
      crawler_version: 1,
    }))).execute();

    const visited: string[] = [];
    let cursorKey = 'k1';
    for (let i = 0; i < 5; i++) {
      const nextKey = await getNextEntryKey('d1', 'test@user.com', cursorKey);
      expect(nextKey).not.toBeNull();
      visited.push(nextKey!);
      cursorKey = nextKey!;
    }
    expect([...visited].sort()).toEqual(['k1', 'k2', 'k3', 'k4', 'k5']);
    expect(visited[4]).toBe('k1');
  });
  it('shows only the highest crawler_version of a key', async () => {
    const now = new Date().toISOString();
    const row = (key: string, crawlerVersion: number, accepted: boolean): NewReview => ({
      key,
      dataset: 'd1',
      extraction_schema: {},
      source_value: 'sv',
      source_mime_type: 'ct',
      source_label: 'lbl',
      source_url: 'url',
      accepted,
      original_extraction: {},
      extracted_data: { version: crawlerVersion },
      last_seen_version: 'v1',
      modified_at: now,
      modified_by: 'zavod',
      deleted_at: null,
      crawler_version: crawlerVersion,
    });
    // k1 has an unaccepted v1 and an accepted v2, k2 only an unaccepted v1.
    await (await getDb()).insertInto('review').values([
      row('k1', 1, false),
      row('k1', 2, true),
      row('k2', 1, false),
    ]).execute();

    const entry = await getExtractionEntry('d1', 'k1');
    expect(entry?.crawler_version).toBe(2);

    const entries = await getExtractionEntries('d1');
    expect(entries.map((e) => e.key).sort()).toEqual(['k1', 'k2']);

    // The unaccepted v1 of k1 is hidden behind its accepted v2.
    expect(await getNextEntryKey('d1', 'test@user.com', 'k2')).toBe('k2');

    await updateExtractionEntry({
      dataset: 'd1',
      key: 'k1',
      crawlerVersion: 1,
      accepted: true,
      extractedData: { edited: true },
      modifiedBy: 'test@user.com',
    });
    const liveRows = await (await getDb()).selectFrom('review')
      .selectAll()
      .where('key', '=', 'k1')
      .where('deleted_at', 'is', null)
      .orderBy('crawler_version')
      .execute();
    expect(liveRows.map((r) => [r.crawler_version, r.extracted_data])).toEqual([
      [1, { edited: true }],
      [2, { version: 2 }],
    ]);
  });
});
