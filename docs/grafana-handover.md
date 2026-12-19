# CHT purge dashboard: handover for the team running Grafana

**What this is.** A tool called cht-purge is removing old documents from a CHT instance, a few
hundred at a time, inside agreed time windows. It records every step in a PostgreSQL database.
This page asks you to add one dashboard and four alert rules to your Grafana (the CHT Watchdog
installation), reading that database. Nothing here changes CHT, CouchDB or the existing Watchdog
dashboards.

**Needs:** Grafana 10.0 or later, no plugins (the PostgreSQL data source is built in).

## What you receive

All files are in `deploy/grafana/` of the cht-purge repository.

| File | Copy it to (inside the Grafana container) |
|---|---|
| `provisioning/datasources/cht-purge.yaml` | `/etc/grafana/provisioning/datasources/` |
| `provisioning/dashboards/cht-purge.yaml` | `/etc/grafana/provisioning/dashboards/` |
| `provisioning/alerting/cht-purge.yaml` | `/etc/grafana/provisioning/alerting/` |
| `dashboards/cht-purge.json` | `/etc/grafana/dashboards/cht-purge/` |

The first three go next to Watchdog's own provisioning files: in a Watchdog checkout they are in
the directory mounted on `/etc/grafana/provisioning`. The dashboard JSON needs a directory of its
own. Either add a bind mount for it to the Grafana service of Watchdog's compose file, for example
`./cht-purge-dashboards:/etc/grafana/dashboards/cht-purge:ro`, or put the JSON in a directory
Grafana already sees and change `options.path` in `provisioning/dashboards/cht-purge.yaml`.
Do not put it where another dashboard provider also reads, or Grafana loads it twice.

Then restart Grafana. Everything appears in a folder named **CHT purge**.

## What you must provide

The cht-purge operators give you three things:

1. **A network path from Grafana to their PostgreSQL** (host and port). On Google Cloud SQL this
   means an authorised network or the Cloud SQL Auth Proxy next to Grafana.
2. **A database role of its own for the dashboard**, with its password, sent through a secure
   channel. That role can read the dashboard's views and nothing else; it cannot write.
3. **The database name.**

You set them as environment variables of the Grafana container (for example in Watchdog's `.env`
file, which must stay out of version control):

```sh
CHT_PURGE_GRAFANA_DB_HOST=10.20.30.40:5432
CHT_PURGE_GRAFANA_DB_USER=purge_dashboard
CHT_PURGE_GRAFANA_DB_NAME=cht_purge
CHT_PURGE_GRAFANA_DB_PASSWORD=...
```

and pass them to the Grafana service (`environment:` in the compose file). The connection is
always encrypted (`sslmode: require`). If you have the server's CA certificate, prefer
`verify-full` in the data source file.

## Alerts

Three rules, evaluated every minute, all labelled `tool=cht-purge`:

| Rule | Fires when |
|---|---|
| Purge run ended in alarm | The last run stopped to protect the application. Clears at the next run. |
| Purge making no progress | No batch for 60 minutes while a run or its time window is open. |
| Index catch-up slow | An index took more than 300 s to catch up after the latest batch of the open run. |

They notify nobody until you route them: add a notification policy matching `tool=cht-purge` to
the contact point the cht-purge operators want. The two thresholds are at the top of
`provisioning/alerting/cht-purge.yaml`.

## Manual import instead of provisioning

1. **Connections → Data sources → Add → PostgreSQL**: host, database, user and password as above,
   TLS/SSL mode `require`. Save and test.
2. **Dashboards → New → Import**: upload `dashboards/cht-purge.json` and choose the data source
   created in step 1.
3. Alert rules can only be provisioned from the file, or recreated by hand from it. Rules
   provisioned from the file expect the data source uid `cht-purge-postgresql`, which a manually
   created data source does not have.

## Checking that it works

1. **Connections → Data sources → CHT purge → Test** says "Database Connection OK".
2. **Dashboards → CHT purge → CHT purge progress** shows a candidate list and a target in the
   selectors at the top, and numbers in "Where are we". Empty panels with "No data" in the
   time-based rows simply mean no batch ran in the selected time range.
3. **Alerting → Alert rules** lists the four rules in folder CHT purge, in state Normal (Purged documents reappeared may be Firing if the operators have open findings; that is expected until they repair them).

If the data source test fails with a permission error, the role was not granted its views: ask
the cht-purge operators to run `cht-purge grant-reporting` (it must be run again after each
upgrade of their database schema).
