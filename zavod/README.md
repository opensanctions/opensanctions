# zavod

Zavod is the FollowTheMoney data factory. It contains a variety of useful functions for building small and reproducible data pipelines that generate FtM graphs.

Documentation: https://zavod.opensanctions.org/

### Trying the redb store

This branch uses the live linker from the local Nomenklatura development
checkout for both backends. The uv source in `pyproject.toml` expects
`opensanctions/` and `nomenklatura/` side by side, with the latter on
`rust-redb-poc` including the store changes. Other environments must also
use that checkout with its native extension built. The published 4.18.2
package lacks these APIs.

Set `ZAVOD_STORE_BACKEND=redb` before running Zavod to build a temporary
graph index from the manifest's pinned statements. DuckDB reads the input.
Closing the store removes the index. Unset the variable to use the default
DuckDB store.

### Building the documentation

```bash
$ pip install -e '.[docs,dev]'
$ mkdocs serve
```
