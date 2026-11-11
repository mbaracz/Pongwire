# TLS

TLS is off by default. Configure it from PEM files:

```java
server.configure(config -> config
    .setTlsConfiguration(TlsConfiguration.forPem(Path.of("fullchain.pem"), Path.of("privkey.pem")))
);
```

The certificate chain is X.509 and the private key is PKCS#8. An encrypted key takes its password as a third
argument, a `char[]` the caller may clear afterwards.
The files are read on every start of the server, so a restart picks up a renewed certificate.
`listen` fails with `IllegalArgumentException` when a file cannot be read or the key does not belong to the
certificate.

## Using an SSLContext

`TlsConfiguration.forSslContext(sslContext)` takes a JDK `SSLContext` built by the application, e.g. from a PKCS#12
key store or an in-memory key.
Its key manager decides which certificate a client gets, so an `X509ExtendedKeyManager` can select one by the host
name the client sends (SNI) or return a renewed certificate without a restart.

A second argument sets the `SSLParameters` of every connection, e.g. the protocols and the cipher suites.
Do not change the object afterwards.

## Client certificates

Require a client certificate with `SSLParameters` and read it in the upgrade handler:

```java
SSLParameters parameters = sslContext.getDefaultSSLParameters();
parameters.setNeedClientAuth(true);

server
    .configure(config -> config.setTlsConfiguration(TlsConfiguration.forSslContext(sslContext, parameters)))
    .onUpgrade((request, response) -> {
        try {
            Certificate[] certificates = request.getSslSession().getPeerCertificates();
            return UpgradeResult.accept(userOf(certificates[0]));
        } catch (SSLPeerUnverifiedException exception) {
            return UpgradeResult.reject();
        }
    });
```

`getSslSession()` returns `null` without TLS, and `getPeerCertificates()` throws `SSLPeerUnverifiedException`
for a client without a certificate, which `setWantClientAuth(true)` lets connect.

## Handshake limits

`handshakeTimeout` (10 seconds by default) runs from the TCP accept, so it covers the TLS handshake as well as the
WebSocket handshake.

TLS handshakes are expensive. When all clients reconnect at once they slow each other down until most of them miss
the timeout. `setMaxConcurrentTlsHandshakes` limits how many run at once and closes a connection past the limit
right away. It is not limited by default. Clients should reconnect with a random delay.

Compression over TLS can reveal secrets through the size of compressed messages, see [Compression](compression.md).
