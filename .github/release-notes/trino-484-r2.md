## Changes since trino-484-r1

- Set `source` or `applicationNamePrefix` in the catalog's `connection-url`
  to name remote queries. If both are set, `source` takes precedence. If
  both are omitted, the remote query source remains `trino-trino`.
- Catalog creation now rejects JDBC URLs with a missing host or an empty
  catalog or schema segment. A single trailing slash is still accepted.
- A new [query guide](https://github.com/kkd927/trino2trino/blob/trino-484-r2/docs/query-guide.md)
  covers queries against a remote Trino server running a different version.
