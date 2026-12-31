# Contributing

Bug reports and pull requests are welcome.
For a new feature or a change to the public API, open an issue first.
Do not report a vulnerability in an issue, see [SECURITY.md](SECURITY.md).

## Building

Pongwire runs on Java 21 or later, but building it takes Maven and JDK 25 or later.
The tests, the benchmarks and the example are written for Java 25.
The main code of the published modules is compiled for Java 21, so it cannot use anything newer.

```shell
mvn verify
```

This runs everything that a change has to pass, except the Autobahn protocol tests.
They need Docker, and CI runs them on every pull request.
To run them yourself, follow [the steps in their README](autobahn/README.md#running).

To run a single test class:

```shell
mvn -pl pongwire-core test -Dtest=PubSubTest
```

## Where tests go

| Directory                      | What it tests                                                  |
|--------------------------------|----------------------------------------------------------------|
| `pongwire-core/src/test`       | the server                                                     |
| `pongwire-jackson/src/test`    | the JSON encoder and decoder                                   |
| `pongwire-micrometer/src/test` | the metrics                                                    |
| `autobahn`                     | the WebSocket protocol, with cases from the Autobahn Testsuite |

Most tests of the server use no network.
`Util.connect` opens a session on an in-memory channel with the same pipeline as a real connection.

## When `verify` fails

| What failed                                 | What to do                                                                               |
|---------------------------------------------|------------------------------------------------------------------------------------------|
| Formatting                                  | Run `mvn spotless:apply`                                                                 |
| Coverage below 95%                          | Test the lines marked red in `pongwire-core/target/site/jacoco/index.html`               |
| A test, with `Netty resource leak detected` | Release the buffer. The message shows where it was used, which can be in an earlier test |
