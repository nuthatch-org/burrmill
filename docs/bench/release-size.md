# Release size per platform, against DuckDB's CLI (#391)

Measured 2026-12-23 from the published downloads: burrmill v0.5.11's release archives (checked
against its `SHA256SUMS`) and DuckDB v2.0.1's CLI archives. MB is 1,000,000 bytes. "Binary" is the
executable inside the archive, as shipped. A burrmill archive also holds the README and both
licences.

| Platform | burrmill binary | DuckDB binary | ratio | burrmill download | DuckDB download | ratio |
|---|---:|---:|---:|---:|---:|---:|
| Linux x86_64 (musl) | 89.6 MB | 74.3 MB | 1.20 | 32.4 MB | 23.3 MB | 1.39 |
| Linux aarch64 (musl) | 74.8 MB | 69.9 MB | 1.07 | 29.4 MB | 21.1 MB | 1.39 |
| macOS aarch64 | 74.3 MB | 66.0 MB | 1.12 | 28.3 MB | 19.3 MB | 1.46 |
| macOS x86_64 | 83.5 MB | 68.9 MB | 1.21 | 31.6 MB | 21.7 MB | 1.46 |
| Windows x86_64 | 111.9 MB | 62.9 MB | 1.78 | 33.9 MB | 19.9 MB | 1.71 |

Burrmill's is the larger download on every platform.

DuckDB's archives are `duckdb-cli-linux-amd64-musl.tar.gz`, `linux-arm64-musl`, `osx-amd64`,
`osx-arm64` (`.tar.gz`) and `windows-amd64.zip`. To measure again:

```sh
gh release download vX.Y.Z -R nuthatch-org/burrmill -D burrmill
gh release download v2.0.1 -R duckdb/duckdb -D duckdb -p 'duckdb-cli-*'
```

then `ls -l` for the downloads and `tar -tvzf` or `unzip -l` for the binaries.

The same binary against datafusion-cli is in [cli-size.md](cli-size.md).
