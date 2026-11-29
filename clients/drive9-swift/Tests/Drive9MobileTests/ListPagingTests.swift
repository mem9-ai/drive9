import Foundation
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif
import XCTest
@testable import Drive9Mobile

/// Paged listings: a bare "?list=1" first, a 413 retried as "?limit=10000", and
/// "next" followed as "?after" until the server stops handing one out.
final class ListPagingTests: XCTestCase {
    var server: MockHTTPServer!

    override func setUp() async throws {
        server = try MockHTTPServer()
        try server.start()
    }

    override func tearDown() async throws {
        server.stop()
        server = nil
    }

    func testListPagingEncodesPlusInCursor() async throws {
        try await assertCursorRoundTrip(name: "a+b.txt", wire: "after=a%2Bb.txt")
    }

    func testListPagingEncodesSemicolonInCursor() async throws {
        try await assertCursorRoundTrip(name: "a;b.txt", wire: "after=a%3Bb.txt")
    }

    /// The server reads the cursor with form decoding, so anything it would turn
    /// into a space or a parameter separator has to travel percent-encoded.
    private func assertCursorRoundTrip(name: String, wire: String) async throws {
        let second = HitCounter()
        server.routeAnyQuery("GET", "/v1/fs/page/") { req in
            switch req.query {
            case "list=1":
                let body = #"{"error":"directory has more entries than one response carries"}"#
                return MockResponse(status: 413, body: Data(body.utf8), contentType: "application/json")
            case "list=1&limit=10000":
                let body = #"{"entries":[{"name":"a.txt","size":0,"isDir":false}],"next":"\#(name)"}"#
                return MockResponse(status: 200, body: Data(body.utf8), contentType: "application/json")
            default:
                XCTAssertEqual(req.query, "list=1&limit=10000&" + wire)
                second.bump()
                let body = #"{"entries":[{"name":"c.txt","size":0,"isDir":false}]}"#
                return MockResponse(status: 200, body: Data(body.utf8), contentType: "application/json")
            }
        }

        let client = Drive9Client(baseUrl: server.baseURL, apiKey: "k")
        let entries = try await client.list(path: "/page/")
        XCTAssertEqual(entries.map(\.name), ["a.txt", "c.txt"])
        XCTAssertEqual(second.get(), 1)
    }

    func testListPagingFollowsCursorFromBareResponse() async throws {
        server.routeAnyQuery("GET", "/v1/fs/bare/") { req in
            if req.query == "list=1" {
                let body = #"{"entries":[{"name":"a.txt","size":0,"isDir":false}],"next":"a.txt"}"#
                return MockResponse(status: 200, body: Data(body.utf8), contentType: "application/json")
            }
            XCTAssertEqual(req.query, "list=1&limit=10000&after=a.txt")
            let body = #"{"entries":[{"name":"b.txt","size":0,"isDir":false}]}"#
            return MockResponse(status: 200, body: Data(body.utf8), contentType: "application/json")
        }

        let client = Drive9Client(baseUrl: server.baseURL, apiKey: "k")
        let entries = try await client.list(path: "/bare/")
        XCTAssertEqual(entries.map(\.name), ["a.txt", "b.txt"])
    }

    func testListPagingRefusesCursorCycle() async throws {
        let hits = HitCounter()
        server.routeAnyQuery("GET", "/v1/fs/cycle/") { req in
            // Cap the fake so a walk that stopped detecting the cycle fails here
            // instead of looping.
            if hits.bumpAndGet() > 4 {
                return MockResponse(status: 500, body: Data(#"{"error":"walk did not stop"}"#.utf8), contentType: "application/json")
            }
            let next: String
            switch req.query {
            case "list=1":
                next = "c1"
            case "list=1&limit=10000&after=c1":
                next = "c2"
            default:
                next = "c1"
            }
            let body = #"{"entries":[],"next":"\#(next)"}"#
            return MockResponse(status: 200, body: Data(body.utf8), contentType: "application/json")
        }

        let client = Drive9Client(baseUrl: server.baseURL, apiKey: "k")
        do {
            _ = try await client.list(path: "/cycle/")
            XCTFail("list() must refuse a cursor cycle")
        } catch {
            guard case let Drive9Exception.Drive9(_, _, detail, _) = error else {
                XCTFail("unexpected error: \(error)")
                return
            }
            XCTAssertTrue(detail.contains("repeated the cursor"), detail)
        }
        XCTAssertEqual(hits.get(), 3)
    }

    func testListPagingStopsWhenPagedRequestRefused() async throws {
        let hits = HitCounter()
        server.routeAnyQuery("GET", "/v1/fs/refused/") { _ in
            if hits.bumpAndGet() > 2 {
                return MockResponse(status: 500, body: Data(#"{"error":"walk did not stop"}"#.utf8), contentType: "application/json")
            }
            let body = #"{"error":"directory has more entries than one response carries"}"#
            return MockResponse(status: 413, body: Data(body.utf8), contentType: "application/json")
        }

        let client = Drive9Client(baseUrl: server.baseURL, apiKey: "k")
        do {
            _ = try await client.list(path: "/refused/")
            XCTFail("list() must surface the server's refusal")
        } catch {
            guard case let Drive9Exception.Drive9(_, statusCode, _, _) = error else {
                XCTFail("unexpected error: \(error)")
                return
            }
            XCTAssertEqual(statusCode, 413)
        }
        XCTAssertEqual(hits.get(), 2)
    }

    func testListPagingDoesNotRestartAfterBareCursor() async throws {
        // A bare 200 can already carry a cursor; a refusal from the page behind it
        // belongs to that walk and must not send it back to the first page.
        let hits = HitCounter()
        server.routeAnyQuery("GET", "/v1/fs/escalated/") { req in
            if req.query == "list=1" {
                _ = hits.bumpAndGet()
                let body = #"{"entries":[{"name":"a.txt","size":0,"isDir":false}],"next":"a.txt"}"#
                return MockResponse(status: 200, body: Data(body.utf8), contentType: "application/json")
            }
            if hits.bumpAndGet() > 2 {
                let body = #"{"error":"the walk should not have restarted"}"#
                return MockResponse(status: 500, body: Data(body.utf8), contentType: "application/json")
            }
            XCTAssertEqual(req.query, "list=1&limit=10000&after=a.txt")
            let body = #"{"error":"the page behind the cursor was refused"}"#
            return MockResponse(status: 413, body: Data(body.utf8), contentType: "application/json")
        }

        let client = Drive9Client(baseUrl: server.baseURL, apiKey: "k")
        do {
            _ = try await client.list(path: "/escalated/")
            XCTFail("list() must surface the refusal")
        } catch {
            guard case let Drive9Exception.Drive9(_, statusCode, _, _) = error else {
                XCTFail("unexpected error: \(error)")
                return
            }
            XCTAssertEqual(statusCode, 413)
        }
        XCTAssertEqual(hits.get(), 2)
    }

    func testListPagingRetriesOnlyA413() async throws {
        let hits = HitCounter()
        server.routeAnyQuery("GET", "/v1/fs/missing/") { req in
            if hits.bumpAndGet() > 1 {
                let body = #"{"error":"a retry must not happen"}"#
                return MockResponse(status: 500, body: Data(body.utf8), contentType: "application/json")
            }
            XCTAssertEqual(req.query, "list=1")
            let body = #"{"error":"not found"}"#
            return MockResponse(status: 404, body: Data(body.utf8), contentType: "application/json")
        }

        let client = Drive9Client(baseUrl: server.baseURL, apiKey: "k")
        do {
            _ = try await client.list(path: "/missing/")
            XCTFail("list() must surface the 404")
        } catch {
            guard case let Drive9Exception.Drive9(_, statusCode, _, _) = error else {
                XCTFail("unexpected error: \(error)")
                return
            }
            XCTAssertEqual(statusCode, 404)
        }
        XCTAssertEqual(hits.get(), 1)
    }
}
