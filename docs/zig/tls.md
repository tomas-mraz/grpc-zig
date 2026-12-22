---
title: TLS & mTLS
description: Enable TLS 1.2+, mandatory ALPN h2, and mutual TLS (mTLS) in native Zig builds with OpenSSL or mbedTLS.
---

# TLS & mTLS

Native Zig builds support optional **TLS 1.2+**, mandatory **`h2` ALPN** negotiation, and explicit PEM credentials. TLS is disabled by default so cleartext builds neither probe nor link any TLS library.

> **Scope:** TLS and mTLS apply to **native Zig builds only**; the C / C++ APIs and transpiled-C release bundles currently support cleartext transport only.

## 1. Enabling TLS at build time

Enable TLS via CLI build flags or dependency options (system OpenSSL by default, or pinned mbedTLS `3.6.6`):

```bash
zig build                               # Cleartext (default)
zig build -Dtls=true                    # Enable TLS with system OpenSSL
zig build -Dtls-backend=mbedtls         # Enable TLS with pinned mbedTLS 3.6.6
```

In your application's `build.zig`, pass `.tls = true` (or `.@"tls-backend" = "mbedtls"`):

```zig
const grpc = b.dependency("grpc_lite", .{
    .target = target,
    .optimize = optimize,
    .protobuf = true,
    .tls = true,
});
```

Selecting a TLS backend enables TLS automatically unless `.tls = false` is explicitly set.

## 2. Client TLS configuration

When creating a `Channel`, provide trusted PEM CA certificates explicitly (clients **never** load the operating system's default CA bundle):

```zig
var channel = try grpc.Channel.init(allocator, "[2001:db8::10]:443", .{
    .tls = .{ .ca_certificates_pem = ca_pem, .server_name = "api.example.com" },
});
defer channel.deinit();
```

A host name target is sent as SNI and verified against the certificate (DNS SAN). For an IP literal target without `server_name`, the certificate must name the target address (IP SAN) and no SNI is sent. With `server_name`, that host name is sent as SNI and verified against the certificate instead. It must be a DNS host name, not an IP address; otherwise `Channel.init` fails with `error.InvalidServerName`.

## 3. Mutual TLS (mTLS)

In mTLS deployments, client and server verify each other's certificates. The client provides an unencrypted PEM private key matching its leaf certificate:

```zig
var channel = try grpc.Channel.init(allocator, "[2001:db8::10]:443", .{
    .tls = .{
        .ca_certificates_pem = ca_pem,
        .server_name = "api.example.com",
        .identity = .{
            .certificate_chain_pem = client_cert_pem,
            .private_key_pem = client_key_pem,
        },
    },
});
```

The server supplies its PEM certificate chain and unencrypted PEM key, and enables client verification via `client_ca_certificates_pem`:

```zig
var server = try grpc.Server.init(allocator, .{
    .tls = .{
        .certificate_chain_pem = server_cert_pem,
        .private_key_pem = server_key_pem,
        .client_ca_certificates_pem = client_ca_pem,
    },
});
```

- Client private keys must match the leaf certificate (`error.CertificateKeyMismatch` otherwise). All PEM inputs are parsed during `init` and can be freed afterward.
- When `client_ca_certificates_pem` is `null` (default), the server does not request a client certificate; once set, missing, expired, or untrusted client certificates fail the handshake. Empty or malformed CA PEM fails `Server.init` explicitly without silently disabling verification.
- Client and server may use separate trust anchors.
- mTLS verifies certificate chain trust only; dynamic credential rotation and per-RPC peer identity authorization are out of scope.

## 4. Backends and protocol rules

- **OpenSSL:** Resolved via `pkg-config` targeting OpenSSL 3.5+ (3.x) or 4.x. Set `PKG_CONFIG_PATH` and dynamic linker paths for non-standard prefixes. When linking `libgrpc_lite.a` outside Zig, link OpenSSL after the archive (`pkg-config --libs openssl`, or `pkg-config --static --libs openssl` for static builds) and build against the target runtime major version.
- **mbedTLS:** Pinned source (`3.6.6`) fetched only when selected and compiled statically for the target with no system OpenSSL dependency. grpc-lite remains MIT-licensed; include notices for the selected TLS backend (Apache-2.0 for OpenSSL; optional Apache-2.0 for mbedTLS).
- **Protocol & verification rules:** Requires TLS 1.2+ and ALPN `h2`. TLS 1.2 restricts ciphers to ECDHE AEAD suites; TLS 1.3 uses corresponding AES-GCM and ChaCha20-Poly1305 suites. `server_name` is verified and sent as SNI; without it the target address is verified against IP SANs and no SNI is sent. Default handshake timeout is 10 s.

## Next steps

- Review targets and reconnects in [Unary calls & Channel](channels-and-unary.md).
- Inspect TLS interop coverage in [Compatibility & scope](../compatibility.md).
- Understand ciphertext batching and write watermarks in [Resource limits](../operations/resource-limits.md).
