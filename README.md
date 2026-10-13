# Infino Solutions Repository

This repository contains various solutions which enable Infino users to
integrate Infino with various other systems, tools, etc. These solutions
may be developed by Infino or third parties, and are provided on an AS-IS
basis for users to adapt and deploy.

## Available Solutions

The following solutions are currently available:

| Path | Description |
| ---- | ----------- |
| `opentelemetry-infino-bridge` | Docker based Infino ingestion bridge to enable users to send OTLP streams into Infino |

## Contributing

We welcome contributions! Contributions can be made as improvements to
existing solutions or as new solutions to novel problems. We recommend
opening an Issue to discuss the contribution ahead of opening a PR, so
that we can better understand the goal or underlying problem the
solution is aiming to address.

Once we have agreement on the solution goal, Infino is happy to review PRs
in this repository.

### Documentation

All solutions must have user-friendly documentation on how they can be
deployed by an Infino user; this is most often in the form of a `README.md`.
We recommend that solutions provide additional documentation for developers
or advanced user situations as appropriate. If third-party technology is
integrated into a solution, it must be highlighted in the documentation.

### Licensing

All solutions are licensed under the [APACHE 2.0](LICENSE) license. Please
review the license before contributing to new or existing solutions. Infino
will not accept solutions that are licensed with viral or other restrictive
terms; we expect all contributions to be under the APACHE 2.0 license.

Please do not add third-party software to this repository, especially
if it contains incompatible licenses; if third-party software is required
as a dependency, we recommend:

1. Third-party software should be downloaded at runtime by the package
   automation, such as using a `docker-compose.yml` or shell script.
1. It must be clear to users that third-party software is required,
   with links provided to the documentation for the software so that
   users can decide for themselves if they can take the dependency.
