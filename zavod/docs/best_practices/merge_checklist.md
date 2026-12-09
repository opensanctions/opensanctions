# Checklist when reviewing a crawler

Some things that are easy to forget but critical for new crawlers. A crawler that breaks
a rule in any guide linked here misses the checklist item that links it.

- Pull request
    - It changes only the dataset's files. Changes to `zavod/` go in their own pull request.
- Metadata
    - All metadata meets [Dataset metadata](../metadata.md), and every claim in it is backed by the source or otherwise justified
- Scope and source
    - It reads the best data path the source offers (see [source recon](source_recon.md))
    - It emits as many entities as are available at the source, including past terms or expired designations the source publishes. A list or endpoint it leaves out is explained in a maintainer note in the YAML
    - It follows the guide for its kind of data: [PEPs](../peps/index.md) or [sanctions](../sanctions/index.md) and [programs](../sanctions/programs.md)
    - Entities carry the identifying attributes the source offers, and nothing is marked active or risky beyond what the source says (see [priorities](priorities.md))
    - It matches crawlers for similar sources, for example in its `list.*` tag and topics
    - Topics follow [topics](topics.md)
- Code
    - It follows [strict interpretation](strict_interpretation.md)
    - It is about as short as the reference crawlers and its effort is proportionate (see [keep the crawler short](patterns.md#keep-the-crawler-short) and [priorities](priorities.md)), and its comments are short
    - It follows [patterns](patterns.md), [lookups](datapatch_lookups.md), [caching](caching.md) and [HTTP operations](http_operations.md)
    - all IDs are created via `Context.make_slug` or `Context.make_id` (it enforces validity) and follow the [entity ID guide](entity_id.md), keyed on raw source values
      - QIDs validated by is_qid are an exception
    - all Persons have a `name` property. Add first and last name via `helpers.apply_name`. Names follow [name cleaning](../extract/names.md)
    - each entity is emitted after the last helper that writes to it, such as `h.make_sanction` (see [patterns](patterns.md#emit-an-entity-after-everything-that-writes-to-it))
- Output
    - A full live run leaves `issues.log` empty
        - **note:** code designed to warn when there are issues with the data if something changes later is very welcome!
    - The entity counts match what the source publishes, and a sample of names, dates and statuses reads correctly against the source
