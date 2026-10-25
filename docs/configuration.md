# K8s-dqlite Configuration

This document describes the configuration options available for k8s-dqlite.

## Configuration

The following configuration options are available listed in a table format:

| Option | Description | Default |
|--------|-------------|---------|
| `--storage-dir` | The directory to store the Dqlite data | `/var/tmp/k8s-dqlite/` |
| `--listen` | The endpoint where Dqlite should listen to | `tcp://127.0.0.1:12379` |
| `--enable-tls` | Enable TLS | `true` |
| `--debug` | `DEPRECIATED`: Enable debug logs | `false` |
| `--log-level` | The log level to use (debug, info, warn, error, fatal) | `info` |
| `--profiling` | Enable debug pprof endpoint | `false` |
| `--profiling-dir` | Directory to use for profiling data | - |
| `--profiling-listen` | The address to listen for pprof endpoint | `127.0.0.1:4000` |
| `--disk-mode` | `DEPRECATED`: (Experimental) Run Dqlite store in disk mode (ignored; dropped in dqlite v1.18.3) | `false` |
| `--tls-client-session-cache-size` | ClientCacheSession size for dial TLS config | `0` |
| `--min-tls-version` | Minimum TLS version for Dqlite endpoint supported values: (tls10, tls11, tls12, tls13) | `tls12` |
| `--metrics` | Enable metrics endpoint | `false` |
| `--otel` | Enable traces endpoint | `false` |
| `--otel-listen` |  The address of the OpenTelemetry endpoint (for gRPC exporter) | `127.0.0.1:4317` |
| `--otel-dir` | The directory to export OpenTelemetry metrics (for file exporter)  | - |
| `--otel-span-name-filter` | Drop OpenTelemetry trace spans that do not match the specified regular expression (regex) filter | - |
| `--otel-span-min-duration-filter` | Drop OpenTelemetry trace spans below the specified time interval (e.g., 10ms) | - |
| `--metrics-listen` | The address to listen for metrics endpoint | `127.0.0.1:9042` |
| `--datastore-busy-timeout` | Maximum amount of time a write waits for a concurrent write transaction to finish before failing with `database is locked`. `0` keeps Dqlite's fail-fast behaviour | `1s` |
| `--datastore-max-idle-connections` | Maximum number of idle connections retained by datastore | `5` |
| `--datastore-max-open-connections` | Maximum number of open connections used by datastore | `5` |
| `--datastore-connection-max-lifetime` | Maximum amount of time a connection may be reused | `60s` |
| `--datastore-connection-max-idle-time` | Maximum amount of time a connection may be idle before being closed | `0s` |
| `--watch-storage-available-size-interval` | Interval to check if the disk is running low on space | `5s` |
| `--watch-storage-available-size-min-bytes` | Minimum required available disk size (in bytes) to continue operation | `10*1024*1024`|
| `--low-available-storage-action` | Action to perform in case the available storage is low | `none` |
| ~~`--admission-control-policy`~~ | `REMOVED` | - |
| ~~`--admission-control-policy-limit`~~ | `REMOVED` | - |
| ~~`--admission-control-only-for-write-queries`~~ | `REMOVED` | - |
| `--watch-query-timeout` | Timeout for querying events in the watch poll loop | `20s` |
| `--watch-progress-notify-interval` | Interval between periodic watch progress notifications. Default is 5s to ensure support for watch progress notifications. | `5s` |

## Observability

The `metrics` endpoint allows you to view the metrics of the k8s-dqlite layer with [Prometheus](https://prometheus.io/).
With k8s-dqlite `v1.2.0` you will need to enable the `metrics` endpoint first before scraping the metrics.

Starting with k8s-dqlite `v1.2.0`, [Otel](https://opentelemetry.io/) can be used to gather insights on
traces on queries to Dqlite using a tool like Jaeger.
To gather insights on traces and metrics locally, run `docker-compose up` in the `./hack/otel` directory.
This sets up the Otel collector, Jaeger, and Prometheus. Navigate to `http://localhost:16686` to view the traces
in Jaeger and to `http://localhost:9090` to view the metrics in Prometheus.

By default, k8s-dqlite uses the `127.0.0.1:4317` address to connect to a gRPC endpoint and export the
OpenTelemetry data. Use ``--otel-listen`` to specify a different endpoint address.

For testing purposes, k8s-dqlite also allows exporting OpenTelemetry traces and metrics to a directory that can be specified using the ``--otel-dir`` argument.

OpenTelemetry trace spans can be filtered using the following arguments:

* ``--otel-span-name-filter`` - use a regex to filter spans by name
* ``--otel-span-min-duration-filter`` -- filter out spans below a given threshold interval

Profiling data can also help identify k8s-dqlite bottlenecks. Use the ``--profiling``
and ``--profiling-dir`` k8s-dqlite arguments to obtain ``pprof`` profiling data,
which will be stored in the specified directory when the k8s-dqlite service
stops.


## Connection Pool Configuration

The connection pool configuration options are available to control the connections to Dqlite:

- [SetMaxOpenConns](https://pkg.go.dev/database/sql#DB.SetMaxOpenConns)
- [SetMaxIdleConns](https://pkg.go.dev/database/sql#DB.SetMaxIdleConns)
- [SetConnMaxIdleTime](https://pkg.go.dev/database/sql#DB.SetConnMaxIdleTime)
- [SetConnMaxLifetime](https://pkg.go.dev/database/sql#DB.SetConnMaxLifetime)

We recommend allowing at least two maximum open connections to Dqlite. For larger clusters,
you may find it advantageous to increase the maximum open connections to Dqlite.

## Write Contention

The Dqlite leader runs one write transaction at a time. `--datastore-busy-timeout` sets how long a
write from another connection, or from another node's k8s-dqlite, waits in Dqlite's queue for the
current transaction to finish. With `0`, Dqlite rejects the colliding write immediately with
`SQLITE_BUSY` and k8s-dqlite retries it in a tight loop; on the leader node those retries can be
exhausted within a few milliseconds and surface as `exec (try: 500): database is locked`.

## Changing the Default Configuration

It is possible to change the default configuration of k8s-dqlite by editing the configuration file and restarting the service.

### MicroK8s

To change the default configuration in MicroK8s, you can edit the file
`/var/snap/microk8s/current/args/k8s-dqlite` and restart k8s-dqlite by running:

```
sudo snap restart microk8s.daemon-k8s-dqlite
```

### Canonical Kubernetes

For Canonical Kubernetes, you can edit `/var/snap/k8s/common/args/k8s-dqlite` and restart k8s-dqlite via:

```
sudo snap restart snap.k8s.k8s-dqlite
```
