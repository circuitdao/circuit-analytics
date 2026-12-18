# circuit-analytics

Block scanner and analytics server for the Circuit protocol on Chia. Scans on-chain coin spends, stores protocol statistics in a local SQLite database, and exposes an HTTP API consumed by the Circuit dapp's analytics page. **ADAPTED FROM CIRCUIT**.

## Installation

```bash
git clone https://github.com/jonsnow-chia/circuit-analytics.git
cd circuit-analytics
cargo run
```

The API will be available on https//localhost:8080. The index.html file can be used to view the synced data. However the database takes a while to sync.




