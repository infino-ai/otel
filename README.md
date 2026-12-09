# Infino OTel

OpenTelemetry for [Infino](https://infino.ai): send OTLP logs, metrics and
traces into Infino tables.

| Path | Description |
| ---- | ----------- |
| [`opentelemetry-infino-bridge`](opentelemetry-infino-bridge) | Docker-based bridge: an OTel Collector receives OTLP and publishes it to NATS JetStream, and a daemon appends it to Infino |

See the [bridge's README](opentelemetry-infino-bridge/README.md) to deploy it.

## Contributing

We welcome contributions. We recommend opening an Issue to discuss a
contribution before opening a PR, so that we can better understand the goal or
the underlying problem it addresses. Once we agree on the goal, Infino is happy
to review PRs in this repository.

### Documentation

Everything here must have user-friendly documentation on how an Infino user
deploys it, most often a `README.md`. We recommend additional documentation for
developers or advanced use as appropriate. If third-party technology is
integrated, the documentation must say so.

### Licensing

This repository is licensed under the [APACHE 2.0](LICENSE) license. Please
review the license before contributing. Infino will not accept contributions
licensed with viral or other restrictive terms; we expect all contributions to
be under the APACHE 2.0 license.

Please do not add third-party software to this repository, especially if it
carries an incompatible license. If third-party software is required as a
dependency:

1. It should be downloaded at runtime by the package automation, such as a
   `docker-compose.yml` or shell script.
1. It must be clear to users that the third-party software is required, with
   links to its documentation so that users can decide for themselves whether
   they can take the dependency.
