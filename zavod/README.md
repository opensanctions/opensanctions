# zavod

Zavod is the FollowTheMoney data factory. It contains a variety of useful functions for building small and reproducible data pipelines that generate FtM graphs.

Documentation: https://zavod.opensanctions.org/

### Trying the redb store

This branch pins a Nomenklatura Git revision with the live linker and
redb store. Building that dependency requires Rust 1.90 or later and
Cargo. Both store backends use the new linker API.

Set `ZAVOD_STORE_BACKEND=redb` before running Zavod to build a temporary
graph index from the manifest's pinned statements. DuckDB reads the input.
Closing the store removes the index. Unset the variable to use the default
DuckDB store.

### Building the documentation

```bash
$ pip install -e '.[docs,dev]'
$ mkdocs serve
```
