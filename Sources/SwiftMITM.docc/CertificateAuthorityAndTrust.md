# Certificate Authority and Trust

Give the authorized client the public CA certificate. Keep the private key with the proxy. Configure origin trust separately.

## Overview

### Generate once and retain both PEM values

``CertificateAuthority/generate(commonName:)`` returns a ``GeneratedAuthority`` containing the live authority, its P-256 private key PEM, and its self-signed root certificate PEM.

Persist the key and certificate as one identity. Keep the private key out of logs, source control, user defaults and unprotected files. SwiftMITM does not choose a persistence mechanism and does not interact with Keychain.

Explain which traffic your app will inspect. Obtain authorization before adding the root to the client trust store. Remove that trust when authorization ends.

### Restore at the public boundary

``CertificateAuthority/init(privateKeyPEM:certificatePEM:)`` validates supplied material before constructing a live authority.

| Error | Meaning |
| --- | --- |
| ``CertificateAuthorityRestorationError/invalidPrivateKey`` | The private-key PEM is malformed or is not a supported P-256 signing key. |
| ``CertificateAuthorityRestorationError/invalidCertificate`` | The certificate PEM or its relevant extensions cannot be parsed. |
| ``CertificateAuthorityRestorationError/privateKeyMismatch`` | The certificate public key does not match the supplied private key. |
| ``CertificateAuthorityRestorationError/certificateNotAuthority`` | CA Basic Constraints are absent or do not authorize CA use. |
| ``CertificateAuthorityRestorationError/certificateCannotSignCertificates`` | Key Usage is absent or does not include certificate signing. |
| ``CertificateAuthorityRestorationError/certificateNotYetValid`` | The certificate validity interval has not begun. |
| ``CertificateAuthorityRestorationError/certificateExpired`` | The certificate validity interval has ended. |
| ``CertificateAuthorityRestorationError/certificateSignatureInvalid`` | The certificate's self-signature is invalid. |

If you pass only `privateKeyPEM`, the initializer creates a new self-signed root with the default subject. To restore the certificate your clients already trust, pass both PEM values.

### Understand issued host identities

The proxy issues leaf certificates for 397 days. It uses DNS names or IP addresses in the subject alternative name extension.

On TCP, the client's SNI selects the origin TLS name and the name on the leaf certificate. Without SNI, explicit CONNECT uses the tunnel authority. Trusted transparent ingress uses the PROXY v2 destination. SNI does not change the network route.

When controlled HTTP/1.1 reconnects to the same origin, the proxy keeps the selected TLS name. A rule that maps the request to another authority changes the name for origin TLS.

Each running ``ProxyServer`` caches up to 256 leaf identities and allows 256 pending certificate requests for distinct hosts. Requests for the same host share the work. A worker creates certificates outside the event loops. Stopping the proxy releases this state.

On HTTP/3, ``HTTP3ProxyServer`` creates a leaf certificate for the fixed route at startup. It rejects a different server name before TLS key agreement.

### Choose origin trust roots

Both listeners use system roots by default. They handle private roots differently.

| Listener | Setting | Effect |
|---|---|---|
| TCP | `additionalTrustRootsPEM` on ``ProxyServer/UpstreamPolicy`` | Adds certificates to the roots the proxy trusts for this connection policy. |
| HTTP/3 | `customPEM` on ``HTTP3TrustRoots`` | Replaces the system roots for this listener. Supply a nonempty list of PEM certificates. |

Neither setting changes system trust. Keep origin verification enabled. On TCP, setting `verifyCertificate` to `false` removes origin identity protection.

A client that pins the origin certificate or public key can reject the proxy certificate.
