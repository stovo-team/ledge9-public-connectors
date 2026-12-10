# Runtime connector plugins

Place connector implementations here as one directory per connector, with a `connector.py` module. The host loads implementations in this directory and exposes the Ledge9 Connector Protocol at root paths using the `X-Connector-Kind` header.

A connector must implement `BaseConnector.principal_for(tenant_id, connection_id)` for each user-owned connection. The host publishes that principal in `GET /scopes`; Ledge9 uses it to bind ingestion jobs to the source owner. This is part of the connector contract and does not represent a user's external account credentials.

The deployment sync job checks this repository every five minutes, switches to a complete checked-out revision, and calls the authenticated `/connectors/reload` endpoint. Adding or updating a plugin does not restart Ledge9 Insight or the connector host.
