## Changes since trino-483-r3

- Set `source` or `applicationNamePrefix` in `connection-url` to name remote
  queries. If both are set, `source` takes precedence. The default is
  `trino-trino`.
- Catalog creation now rejects JDBC URLs with a missing host or an empty
  catalog or schema segment. A single trailing slash is still accepted.
