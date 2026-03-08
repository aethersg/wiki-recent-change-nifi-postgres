# NiFi Integration

This project now runs NiFi as the middle layer between the fetcher and Postgres.

## Runtime flow

1. `app/main.py` fetches Wikimedia recent changes and builds structured JSON records.
2. The app posts records to NiFi endpoint `http://nifi:9080/wiki-recent-changes`.
3. NiFi flow `ListenHTTP -> PutDatabaseRecord` writes rows into Postgres.

## Bootstrap

`nifi/bootstrap/main.py` configures NiFi automatically at startup:

- Creates `Postgres DBCP` controller service.
- Creates `Wiki Json Reader` controller service.
- Creates processors:
  - `Receive Wiki Records` (`ListenHTTP`)
  - `Write Wiki Records to Postgres` (`PutDatabaseRecord`)
- Wires `success` relationship from ListenHTTP to PutDatabaseRecord.
- Enables controller service and starts both processors.
