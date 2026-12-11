# Contributing

## Build and test

```sh
mise install                                # .NET SDK from mise.toml
dotnet test --project tests/AmqpClient.Tests # needs a broker on localhost:5672
dotnet run --project tests/AmqpClient.AotCheck # the client without reflection-based JSON, needs a broker
dotnet tool restore && dotnet csharpier format .   # formats to 100 columns
```

## Test settings

The tests read these environment variables:

| Variable | Default | Use |
|---|---|---|
| `AMQP_URL` | `amqp://guest:guest@localhost:5672/` | The broker for the tests and for `AotCheck`. |
| `AMQP_MGMT_URL` | `http://localhost:15672/` | The management API of that broker. |
| `AMQPS_URL` | none | The URL of the broker's AMQPS port, for example `amqps://guest:guest@localhost:5671`. |
| `AMQPS_CA_CERT` | none | The PEM file of the CA that signed the broker's certificate. |
| `AMQP_FUZZ_ITERATIONS` | 100 | How many random seeds the lifecycle fuzz test runs. |
| `AMQP_FUZZ_SEED` | none | Runs the lifecycle fuzz test with this seed only, to replay a failure. |

The TLS tests run only when `AMQPS_URL` and `AMQPS_CA_CERT` are set. The certificate must name `localhost` and not `127.0.0.1`. The LavinMQ job in `.github/workflows/ci.yml` shows how to make one.

## Checks in CI

`.github/workflows/ci.yml` runs these checks. Run them before you open a pull request:

```sh
dotnet tool restore
dotnet csharpier check .
dotnet format style --verify-no-changes
dotnet format analyzers --verify-no-changes
dotnet build -c Release                                          # warnings are errors
dotnet test -c Release --no-build --project tests/AmqpClient.Tests
dotnet run -c Release --no-build --project tests/AmqpClient.AotCheck
dotnet pack -c Release                                           # validates the packages
```

CI runs the tests against LavinMQ on Linux and macOS, and against RabbitMQ 4.4 on Linux and Windows.

## API reference

The API reference comes from the XML doc comments. To build it and look at it locally:

```sh
cp README.md docs/index.md
dotnet docfx docs/docfx.json --warningsAsErrors --serve
```

A `v*` tag publishes it to https://cloudamqp.github.io/amqp-client.net/, so the site shows the latest release. To publish it again, run the Documentation workflow by hand on the tag of the last release. A run on a branch or a pull request only builds it.

## Public API

Both projects under `src` list their public API in `PublicAPI.Shipped.txt` (the last release) and `PublicAPI.Unshipped.txt` (changes since then). A public member that is not listed fails the build with RS0016, and a listed member that no longer exists fails it with RS0017.

When you add a public member, add it to `PublicAPI.Unshipped.txt`. The analyzer can do that for you:

```sh
dotnet format analyzers src/AmqpClient/AmqpClient.csproj --diagnostics RS0016 --severity warn
```

Use `src/AmqpClient.Hosting/AmqpClient.Hosting.csproj` for the hosting package. Check the diff of the file afterwards: the fix has removed lines of other records. When you remove or change a public member, remove its old line. A release moves the lines to `PublicAPI.Shipped.txt` (see `RELEASING.md`).
