package pl.mbaracz.pongwire;

import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.IdentityCipherSuiteFilter;
import io.netty.handler.ssl.JdkSslContext;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;

import java.io.File;
import java.security.GeneralSecurityException;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.security.interfaces.EdECKey;
import java.util.List;

/**
 * Creation of the server's TLS context from its {@link TlsConfiguration}.
 */
final class ServerSslContext {

    private ServerSslContext() {
    }

    /**
     * Creates the Netty context for the TLS configuration.
     *
     * @param configuration the TLS configuration, or null for a server without TLS.
     * @return the context, or null without a TLS configuration.
     * @throws IllegalArgumentException if the certificate or the key cannot be read, do not belong together,
     *                                  or the context cannot be created from them.
     */
    static SslContext create(TlsConfiguration configuration) {
        if (configuration == null) {
            return null;
        }

        if (configuration.sslContext() != null) {
            // Netty would enable its own cipher suites and protocols, so the context's server engine says which to keep
            SSLEngine defaults = configuration.sslContext().createSSLEngine();
            defaults.setUseClientMode(false);

            return new JdkSslContext(
                configuration.sslContext(),
                false,
                List.of(defaults.getEnabledCipherSuites()),
                IdentityCipherSuiteFilter.INSTANCE,
                null,
                ClientAuth.NONE,
                defaults.getEnabledProtocols(),
                false
            );
        }

        File certificateChain = configuration.certificateChain().toFile();
        File privateKey = configuration.privateKey().toFile();
        X509Certificate[] chain;
        PrivateKey key;

        // Read once and handed to Netty as objects, so a rotation between two reads cannot pair the certificate
        // of one version with the key of another
        try {
            chain = PemFiles.certificates(certificateChain);
            key = PemFiles.privateKey(privateKey, configuration.privateKeyPassword());
        } catch (Exception exception) {
            throw new IllegalArgumentException(
                "The certificate chain " + certificateChain + " or private key " + privateKey + " cannot be read: " + exception.getMessage(),
                exception
            );
        }

        try {
            checkKeyMatchesCertificate(chain[0], key);
            return SslContextBuilder.forServer(key, chain).build();
        } catch (SSLException | RuntimeException exception) {
            throw new IllegalArgumentException(
                "Could not create the server TLS context from " + certificateChain + " and " + privateKey + ": " + exception.getMessage(),
                exception
            );
        }
    }

    /**
     * Checks that the private key belongs to the first certificate of the chain by signing with the key and verifying
     * with the certificate. Netty accepts a mismatched pair, and every TLS handshake would fail later.
     *
     * @param certificate the first certificate of the chain.
     * @param key         the private key.
     */
    private static void checkKeyMatchesCertificate(X509Certificate certificate, PrivateKey key) {
        String algorithm = signatureAlgorithm(certificate.getPublicKey());

        // shortcut: other key types are not checked, add their signature algorithm when a user needs one
        if (algorithm == null) {
            return;
        }

        try {
            byte[] nonce = new byte[32];
            new SecureRandom().nextBytes(nonce);

            Signature signer = Signature.getInstance(algorithm);
            signer.initSign(key);
            signer.update(nonce);
            byte[] signature = signer.sign();

            Signature verifier = Signature.getInstance(algorithm);
            verifier.initVerify(certificate);
            verifier.update(nonce);

            if (verifier.verify(signature)) {
                return;
            }
        } catch (GeneralSecurityException exception) {
            throw new IllegalArgumentException("The private key does not match the certificate", exception);
        }

        throw new IllegalArgumentException("The private key does not match the certificate");
    }

    /**
     * Returns the signature algorithm to check a key pair with, or null for a key type that is not checked.
     * The JDK reports both Edwards curves as EdDSA, the curve tells them apart.
     */
    static String signatureAlgorithm(PublicKey publicKey) {
        return switch (publicKey.getAlgorithm()) {
            case "RSA" -> "SHA256withRSA";
            case "EC" -> "SHA256withECDSA";
            case "Ed25519", "Ed448", "EdDSA" -> publicKey instanceof EdECKey edwardsKey ? edwardsKey.getParams().getName() : null;
            default -> null;
        };
    }

    /**
     * Reads PEM files with the parsers Netty uses, which are only available to subclasses of SslContext.
     */
    private abstract static class PemFiles extends SslContext {

        static X509Certificate[] certificates(File file) throws CertificateException {
            return toX509Certificates(file);
        }

        static PrivateKey privateKey(File file, String password) throws Exception {
            return toPrivateKey(file, password);
        }
    }
}
