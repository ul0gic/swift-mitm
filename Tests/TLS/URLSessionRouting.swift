import Foundation
import Network
import NIOConcurrencyHelpers
import NIOSSL
import Security
import XCTest

import SwiftMITM

func trustedURLSession(
    port: Int,
    authority: CertificateAuthority,
    originHost: String,
    originPort: Int,
    protocolName: String
) throws -> URLSession {
    let configuration = URLSessionConfiguration.ephemeral
    configuration.timeoutIntervalForRequest = 10
    let proxyPort = try XCTUnwrap(UInt16(exactly: port))
    let endpointPort = try XCTUnwrap(NWEndpoint.Port(rawValue: proxyPort))
    let proxyConfiguration = ProxyConfiguration(httpCONNECTProxy: .hostPort(host: "127.0.0.1", port: endpointPort))
    let native = proxyConfiguration._nw
    nw_proxy_config_clear_match_domains(native)
    nw_proxy_config_clear_excluded_domains(native)
    originHost.withCString { nw_proxy_config_add_match_domain(native, $0) }
    nw_proxy_config_set_failover_allowed(native, false)
    assertNativeProxyConfiguration(proxyConfiguration, originHost: originHost, phase: "prepared")
    configuration.proxyConfigurations = [proxyConfiguration]
    let der = try NIOSSLCertificate(bytes: Array(authority.caCertificatePEM.utf8), format: .pem).toDERBytes()
    let root = try XCTUnwrap(SecCertificateCreateWithData(nil, Data(der) as CFData))
    let delegate = URLSessionTrust(root: root, protocolName: protocolName)
    let session = URLSession(configuration: configuration, delegate: delegate, delegateQueue: nil)
    let copied = session.configuration.proxyConfigurations
    XCTAssertEqual(copied.count, 1)
    for proxy in copied.prefix(4) {
        assertNativeProxyConfiguration(proxy, originHost: originHost, phase: "copied")
    }
    reportURLSessionConfiguration(session, proxyPort: port, originHost: originHost, originPort: originPort)
    return session
}

private func reportURLSessionConfiguration(
    _ session: URLSession,
    proxyPort: Int,
    originHost: String,
    originPort: Int
) {
    let proxies = session.configuration.proxyConfigurations
    let endpoints = "expectedProxy=127.0.0.1:\(proxyPort), expectedOrigin=\(originHost):\(originPort)"
    let configuration = "URLSession copied configuration: \(endpoints), proxies=\(proxies.count)\n"
    FileHandle.standardError.write(Data(configuration.utf8))
    for (index, proxy) in proxies.prefix(4).enumerated() {
        let matches = proxy.matchDomains.prefix(4).map { String($0.prefix(128)) }
        let exclusions = proxy.excludedDomains.prefix(4).map { String($0.prefix(128)) }
        let facts = "proxy=\(index), failover=\(proxy.allowFailover), "
            + "matchCount=\(proxy.matchDomains.count), matches=\(matches), "
            + "excludedCount=\(proxy.excludedDomains.count), exclusions=\(exclusions)"
        FileHandle.standardError.write(Data("URLSession copied proxy: \(facts)\n".utf8))
    }
}

private func assertNativeProxyConfiguration(_ proxy: ProxyConfiguration, originHost: String, phase: String) {
    var matches: [String?] = []
    var exclusions: [String?] = []
    nw_proxy_config_enumerate_match_domains(proxy._nw) { matches.append(String(validatingCString: $0)) }
    nw_proxy_config_enumerate_excluded_domains(proxy._nw) { exclusions.append(String(validatingCString: $0)) }
    let failover = nw_proxy_config_get_failover_allowed(proxy._nw)
    XCTAssertEqual(matches, [Optional(originHost)])
    XCTAssertEqual(exclusions, [])
    XCTAssertFalse(failover)
    let shownMatches = matches.prefix(4).map { $0?.prefix(128) }
    let shownExclusions = exclusions.prefix(4).map { $0?.prefix(128) }
    let facts = "phase=\(phase), failover=\(failover), matchCount=\(matches.count), matches=\(shownMatches), "
        + "excludedCount=\(exclusions.count), exclusions=\(shownExclusions)"
    FileHandle.standardError.write(Data("URLSession native proxy: \(facts)\n".utf8))
}

func assertURLSessionBody(_ session: URLSession, host: String, port: Int) async throws {
    let url = try XCTUnwrap(URL(string: "https://\(host):\(port)/"))
    let (data, response) = try await session.data(from: url)
    XCTAssertEqual(data, Data(repeating: 0x41, count: 32))
    XCTAssertEqual((response as? HTTPURLResponse)?.statusCode, 200)
}

func assertURLSessionRouting(_ session: URLSession) throws {
    let delegate = try XCTUnwrap(session.delegate as? URLSessionTrust)
    delegate.assertObservedRoute()
}

private final class URLSessionTrust: NSObject, URLSessionTaskDelegate, @unchecked Sendable {
    private struct RouteObservation { var received = false; var matches = false }
    private let observedRoute = NIOLockedValueBox(RouteObservation())
    let root: SecCertificate
    let protocolName: String

    init(root: SecCertificate, protocolName: String) {
        self.root = root
        self.protocolName = protocolName
    }

    func urlSession(_ session: URLSession, task: URLSessionTask, didFinishCollecting metrics: URLSessionTaskMetrics) {
        let matches = metrics.transactionMetrics.contains {
            $0.isProxyConnection && (protocolName != "h2" || $0.networkProtocolName == "h2")
        }
        observedRoute.withLockedValue { $0 = RouteObservation(received: true, matches: matches) }
        XCTAssertTrue(matches, "URLSession must observe the configured proxy and expected protocol")
        for (index, transaction) in metrics.transactionMetrics.prefix(4).enumerated() {
            let facts = "transaction=\(index), proxy=\(transaction.isProxyConnection), "
                + "reused=\(transaction.isReusedConnection), "
                + "protocol=\(String(describing: transaction.networkProtocolName?.prefix(32))), "
                + "localAddress=\(String(describing: transaction.localAddress?.prefix(128))), "
                + "localPort=\(String(describing: transaction.localPort)), "
                + "remoteAddress=\(String(describing: transaction.remoteAddress?.prefix(128))), "
                + "remotePort=\(String(describing: transaction.remotePort))"
            FileHandle.standardError.write(Data("URLSession route metrics: \(facts)\n".utf8))
        }
    }

    func assertObservedRoute() {
        let observed = observedRoute.withLockedValue { $0 }
        guard observed.received else {
            XCTFail("URLSession routing proof unavailable: metrics callback not observed")
            return
        }
        XCTAssertTrue(observed.matches, "URLSession observed metrics did not prove proxy and protocol")
    }

    func urlSession(
        _ session: URLSession,
        didReceive challenge: URLAuthenticationChallenge,
        completionHandler: @escaping (URLSession.AuthChallengeDisposition, URLCredential?) -> Void
    ) {
        guard challenge.protectionSpace.authenticationMethod == NSURLAuthenticationMethodServerTrust else {
            XCTFail("URLSession unexpected authentication method: \(challenge.protectionSpace.authenticationMethod)")
            completionHandler(.cancelAuthenticationChallenge, nil)
            return
        }
        guard let trust = challenge.protectionSpace.serverTrust else {
            XCTFail("URLSession server-trust challenge omitted trust")
            completionHandler(.cancelAuthenticationChallenge, nil)
            return
        }
        let anchorStatus = SecTrustSetAnchorCertificates(trust, [root] as CFArray)
        let exclusiveStatus = SecTrustSetAnchorCertificatesOnly(trust, true)
        guard anchorStatus == errSecSuccess, exclusiveStatus == errSecSuccess else {
            XCTFail("URLSession custom-root setup failed: anchor=\(anchorStatus), exclusive=\(exclusiveStatus)")
            completionHandler(.cancelAuthenticationChallenge, nil)
            return
        }
        var failure: CFError?
        guard SecTrustEvaluateWithError(trust, &failure) else {
            let facts = trustDiagnostic(trust: trust, expectedRoot: root, failure: failure)
            XCTFail("URLSession trust denied: \(facts); host=\(challenge.protectionSpace.host)")
            completionHandler(.cancelAuthenticationChallenge, nil)
            return
        }
        let expectedDER = SecCertificateCopyData(root) as Data
        guard let chain = SecTrustCopyCertificateChain(trust) as? [SecCertificate],
              chain.contains(where: { SecCertificateCopyData($0) as Data == expectedDER }) else {
            XCTFail("URLSession evaluated chain omitted expected MITM root")
            completionHandler(.cancelAuthenticationChallenge, nil)
            return
        }
        let facts = "expectedRootPresent=true, chainCount=\(chain.count)"
        FileHandle.standardError.write(Data("URLSession evaluated trust: \(facts)\n".utf8))
        completionHandler(.useCredential, URLCredential(trust: trust))
    }
}

private func trustDiagnostic(trust: SecTrust, expectedRoot: SecCertificate, failure: CFError?) -> String {
    let chainFacts: String
    if let chain = SecTrustCopyCertificateChain(trust) as? [SecCertificate] {
        let expectedDER = SecCertificateCopyData(expectedRoot) as Data
        let rootPresent = chain.contains { SecCertificateCopyData($0) as Data == expectedDER }
        chainFacts = "chainCount=\(chain.count), expectedRootPresent=\(rootPresent)"
    } else {
        chainFacts = "certificateChainUnavailable"
    }
    guard let failure else { return chainFacts + "; no evaluation error supplied" }
    let description = String(String(describing: CFErrorCopyDescription(failure)).prefix(512))
    let reason = String(String(describing: CFErrorCopyFailureReason(failure)).prefix(512))
    return chainFacts + "; domain=\(String(describing: CFErrorGetDomain(failure))), code=\(CFErrorGetCode(failure)); "
        + "description=\(description); reason=\(reason)"
}
