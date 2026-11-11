# Example application

`pongwire-example` is a chat server that uses most of the library: TLS, JSON messages, bearer token authentication,
a topic every client is subscribed to, heartbeat, idle timeout, backpressure and a callback executor on virtual
threads.
The source is [ExampleWsServer.java](../pongwire-example/src/main/java/example/ExampleWsServer.java).

## Running it

The server needs a certificate. A self-signed one is enough to try it:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=localhost" \
    -addext "subjectAltName=DNS:localhost" -keyout key.pem -out cert.pem
```

Install the libraries, then start the server on port 8443:

```sh
mvn install -DskipTests

AUTH_TOKEN=secret TLS_CERTIFICATE=cert.pem TLS_PRIVATE_KEY=key.pem \
    mvn -pl pongwire-example compile org.codehaus.mojo:exec-maven-plugin:3.6.4:java \
    -Dexec.mainClass=example.ExampleWsServer
```

All three environment variables are required.

## Using it

Connect to `wss://localhost:8443/chat` with the header `Authorization: Bearer secret`.
A request without the token is answered with `401`.

Send a message as JSON:

```json
{"text": "hello"}
```

Every connected client receives it with the author the server took from the authenticated session:

```json
{"author": "api-client", "text": "hello"}
```

The example has one token, so every client has the same author.

## Stopping it

On `SIGTERM` or Ctrl+C the shutdown hook calls `stop()`, which sends the clients a `1001` close frame, and then
closes the callback executor.
