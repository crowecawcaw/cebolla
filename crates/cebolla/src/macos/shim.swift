// File Provider shim. Everything here is a thin translation between the
// NSFileProviderReplicatedExtension callbacks and `cebolla_call` in Rust.
import FileProvider
import Foundation
import ServiceManagement
import UniformTypeIdentifiers

private typealias DoneFn = @convention(c) (UnsafeMutableRawPointer, UnsafePointer<CChar>) -> Void
private typealias ProgressFn = @convention(c) (UnsafeMutableRawPointer, UInt64, UInt64) -> Void

@_silgen_name("cebolla_call")
private func cebolla_call(_ method: UnsafePointer<CChar>, _ args: UnsafePointer<CChar>, _ ctx: UnsafeMutableRawPointer,
                             _ done: DoneFn, _ progress: ProgressFn) -> UInt64
@_silgen_name("cebolla_cancel")
private func cebolla_cancel(_ request: UInt64)
@_silgen_name("cebolla_pending")
private func cebolla_pending(_ json: UnsafePointer<CChar>)

// MARK: - Wire types

private struct WireItem: Codable {
    let id: String
    let parent: String
    let name: String
    let is_dir: Bool
    let size: Int64
    let mtime: Double?
    let ctime: Double?
    let content_version: String
    let meta_version: String
    let read_only: Bool
}

private struct WireError: Codable, Error {
    let kind: String
    let message: String
    let existing: WireItem?
}

private struct Reply<T: Decodable>: Decodable {
    let ok: T?
    let err: WireError?
}

private struct Empty: Codable {}
private struct Listing: Codable { let items: [WireItem]; let next: String? }
private struct AnchorReply: Codable { let anchor: String }
private struct Changes: Codable { let updated: [WireItem]; let deleted: [String]; let anchor: String }

/// Keeps a request's Swift side alive while Rust works on it.
private final class Pending {
    let progress: Progress?
    let finish: (Data) -> Void
    init(progress: Progress?, finish: @escaping (Data) -> Void) {
        self.progress = progress
        self.finish = finish
    }
}

/// Start a request in Rust. `then` runs on a Rust thread when it completes.
/// Cancelling `progress` cancels the request (and the backend's future).
private func call<R: Decodable>(_ method: String, _ args: [String: Any?], as _: R.Type, progress: Progress? = nil,
                                then: @escaping (Result<R, WireError>) -> Void) {
    let clean = args.compactMapValues { $0 }
    guard let data = try? JSONSerialization.data(withJSONObject: clean), let json = String(data: data, encoding: .utf8) else {
        then(.failure(WireError(kind: "other", message: "could not encode \(method)", existing: nil)))
        return
    }
    let pending = Pending(progress: progress) { bytes in
        guard let reply = try? JSONDecoder().decode(Reply<R>.self, from: bytes) else {
            then(.failure(WireError(kind: "other", message: "could not decode reply to \(method)", existing: nil)))
            return
        }
        if let err = reply.err {
            then(.failure(err))
        } else if let ok = reply.ok {
            then(.success(ok))
        } else {
            then(.failure(WireError(kind: "other", message: "empty reply to \(method)", existing: nil)))
        }
    }
    let ctx = Unmanaged.passRetained(pending).toOpaque()
    let done: DoneFn = { ctx, reply in
        let pending = Unmanaged<Pending>.fromOpaque(ctx).takeRetainedValue()
        pending.finish(Data(bytes: reply, count: strlen(reply)))
        // The system treats the request as running until its progress finishes.
        if let progress = pending.progress, !progress.isCancelled {
            if progress.totalUnitCount <= 0 { progress.totalUnitCount = 1 }
            progress.completedUnitCount = progress.totalUnitCount
        }
    }
    let report: ProgressFn = { ctx, done, total in
        guard let progress = Unmanaged<Pending>.fromOpaque(ctx).takeUnretainedValue().progress else { return }
        if total > 0 { progress.totalUnitCount = Int64(total) }
        progress.completedUnitCount = Int64(done)
    }
    let request = method.withCString { m in json.withCString { a in cebolla_call(m, a, ctx, done, report) } }
    progress?.cancellationHandler = { cebolla_cancel(request) }
}

private func nsError(_ e: WireError) -> NSError {
    switch e.kind {
    case "not_found":
        return NSFileProviderError(.noSuchItem) as NSError
    case "already_exists":
        if let existing = e.existing {
            return NSError.fileProviderErrorForCollision(with: Item(existing)) as NSError
        }
        return NSError(domain: NSCocoaErrorDomain, code: NSFileWriteFileExistsError)
    case "permission_denied":
        return NSError(domain: NSCocoaErrorDomain, code: NSFileWriteNoPermissionError)
    case "unsupported":
        return NSError(domain: NSCocoaErrorDomain, code: NSFeatureUnsupportedError)
    case "unavailable":
        return NSFileProviderError(.serverUnreachable) as NSError
    case "unauthenticated":
        return NSFileProviderError(.notAuthenticated) as NSError
    case "quota_exceeded":
        return NSFileProviderError(.insufficientQuota) as NSError
    case "anchor_expired":
        return NSFileProviderError(.syncAnchorExpired) as NSError
    case "cancelled":
        return NSError(domain: NSCocoaErrorDomain, code: NSUserCancelledError)
    default:
        if #available(macOS 13.0, *) {
            return NSFileProviderError(.cannotSynchronize) as NSError
        }
        return NSFileProviderError(.serverUnreachable) as NSError
    }
}

// The root is the empty string on the Rust side.
private func ident(_ s: String) -> NSFileProviderItemIdentifier {
    s.isEmpty ? .rootContainer : NSFileProviderItemIdentifier(rawValue: s)
}

private func wireId(_ i: NSFileProviderItemIdentifier) -> String {
    i == .rootContainer ? "" : i.rawValue
}

// MARK: - Item

private final class Item: NSObject, NSFileProviderItem {
    let w: WireItem
    init(_ w: WireItem) { self.w = w }

    var itemIdentifier: NSFileProviderItemIdentifier { ident(w.id) }
    var parentItemIdentifier: NSFileProviderItemIdentifier { ident(w.parent) }
    var filename: String { w.name }
    var contentType: UTType {
        if w.is_dir { return .folder }
        let ext = (w.name as NSString).pathExtension
        return (ext.isEmpty ? nil : UTType(filenameExtension: ext)) ?? .data
    }
    var capabilities: NSFileProviderItemCapabilities {
        if w.is_dir {
            if w.read_only { return [.allowsReading, .allowsContentEnumerating] }
            return [.allowsReading, .allowsContentEnumerating, .allowsAddingSubItems, .allowsRenaming, .allowsReparenting, .allowsDeleting]
        }
        if w.read_only { return [.allowsReading, .allowsEvicting] }
        return [.allowsReading, .allowsWriting, .allowsRenaming, .allowsReparenting, .allowsDeleting, .allowsEvicting]
    }
    var documentSize: NSNumber? { w.is_dir ? nil : NSNumber(value: w.size) }
    var contentModificationDate: Date? { w.mtime.map { Date(timeIntervalSince1970: $0) } }
    var creationDate: Date? { w.ctime.map { Date(timeIntervalSince1970: $0) } }
    var itemVersion: NSFileProviderItemVersion {
        NSFileProviderItemVersion(contentVersion: Data(w.content_version.utf8), metadataVersion: Data(w.meta_version.utf8))
    }
}

// MARK: - Extension

private var sharedManager: NSFileProviderManager?

@objc(CebollaFileProviderExtension)
final class FileProviderExtension: NSObject, NSFileProviderReplicatedExtension {
    let domain: NSFileProviderDomain
    let manager: NSFileProviderManager?

    required init(domain: NSFileProviderDomain) {
        self.domain = domain
        self.manager = NSFileProviderManager(for: domain)
        super.init()
        sharedManager = manager
        call("init", [:], as: Empty.self) { _ in }
        reportPendingItems {}
    }

    func invalidate() {}

    /// The system's queue of items waiting to sync changed.
    func pendingItemsDidChange(completionHandler: @escaping () -> Void) {
        reportPendingItems(then: completionHandler)
    }

    private func reportPendingItems(then: @escaping () -> Void) {
        guard #available(macOS 11.3, *), let enumerator = manager?.enumeratorForPendingItems() else { return then() }
        PendingReader(enumerator, then: then).read(from: NSFileProviderPage(Data()))
    }

    func item(for identifier: NSFileProviderItemIdentifier, request: NSFileProviderRequest,
              completionHandler: @escaping (NSFileProviderItem?, Error?) -> Void) -> Progress {
        if identifier == .trashContainer || identifier == .workingSet {
            completionHandler(nil, NSFileProviderError(.noSuchItem))
            return Progress()
        }
        let progress = Progress(totalUnitCount: 1)
        call("item", ["id": wireId(identifier)], as: WireItem.self, progress: progress) { result in
            switch result {
            case .success(let w): completionHandler(Item(w), nil)
            case .failure(let e): completionHandler(nil, nsError(e))
            }
        }
        return progress
    }

    func fetchContents(for itemIdentifier: NSFileProviderItemIdentifier, version requestedVersion: NSFileProviderItemVersion?,
                       request: NSFileProviderRequest,
                       completionHandler: @escaping (URL?, NSFileProviderItem?, Error?) -> Void) -> Progress {
        // Rust reports bytes; until the first report the total is unknown.
        let progress = Progress(totalUnitCount: -1)
        guard let tmp = try? manager?.temporaryDirectoryURL() else {
            completionHandler(nil, nil, NSFileProviderError(.serverUnreachable))
            return progress
        }
        let dest = tmp.appendingPathComponent(UUID().uuidString)
        call("fetch", ["id": wireId(itemIdentifier), "dest": dest.path], as: WireItem.self, progress: progress) { result in
            switch result {
            case .success(let w):
                completionHandler(dest, Item(w), nil)
            case .failure(let e):
                try? FileManager.default.removeItem(at: dest)
                completionHandler(nil, nil, nsError(e))
            }
        }
        return progress
    }

    func createItem(basedOn itemTemplate: NSFileProviderItem, fields: NSFileProviderItemFields, contents url: URL?,
                    options: NSFileProviderCreateItemOptions = [], request: NSFileProviderRequest,
                    completionHandler: @escaping (NSFileProviderItem?, NSFileProviderItemFields, Bool, Error?) -> Void) -> Progress {
        let type = itemTemplate.contentType ?? .data
        if type == .symbolicLink || type == .aliasFile {
            // Not representable yet; the system keeps the item local and marks it as not syncing.
            completionHandler(nil, [], false, NSError(domain: NSCocoaErrorDomain, code: NSFeatureUnsupportedError))
            return Progress()
        }
        let args: [String: Any?] = [
            "parent": wireId(itemTemplate.parentItemIdentifier),
            "name": itemTemplate.filename,
            "is_dir": type == .folder || (url == nil && type.conforms(to: .directory)),
            "content": url?.path,
            "may_exist": options.contains(.mayAlreadyExist),
        ]
        let progress = Progress(totalUnitCount: 1)
        call("create", args, as: WireItem.self, progress: progress) { result in
            switch result {
            case .success(let w): completionHandler(Item(w), [], false, nil)
            case .failure(let e): completionHandler(nil, [], false, nsError(e))
            }
        }
        return progress
    }

    func modifyItem(_ item: NSFileProviderItem, baseVersion version: NSFileProviderItemVersion,
                    changedFields: NSFileProviderItemFields, contents newContents: URL?,
                    options: NSFileProviderModifyItemOptions = [], request: NSFileProviderRequest,
                    completionHandler: @escaping (NSFileProviderItem?, NSFileProviderItemFields, Bool, Error?) -> Void) -> Progress {
        var args: [String: Any?] = ["id": wireId(item.itemIdentifier)]
        if changedFields.contains(.filename) { args["name"] = item.filename }
        if changedFields.contains(.parentItemIdentifier) { args["parent"] = wireId(item.parentItemIdentifier) }
        if changedFields.contains(.contents), let url = newContents { args["content"] = url.path }
        let progress = Progress(totalUnitCount: 1)
        call("modify", args, as: WireItem.self, progress: progress) { result in
            switch result {
            case .success(let w): completionHandler(Item(w), [], false, nil)
            case .failure(let e): completionHandler(nil, [], false, nsError(e))
            }
        }
        return progress
    }

    func deleteItem(identifier: NSFileProviderItemIdentifier, baseVersion version: NSFileProviderItemVersion,
                    options: NSFileProviderDeleteItemOptions = [], request: NSFileProviderRequest,
                    completionHandler: @escaping (Error?) -> Void) -> Progress {
        let progress = Progress(totalUnitCount: 1)
        call("delete", ["id": wireId(identifier)], as: Empty.self, progress: progress) { result in
            switch result {
            case .success: completionHandler(nil)
            case .failure(let e): completionHandler(nsError(e))
            }
        }
        return progress
    }

    func enumerator(for containerItemIdentifier: NSFileProviderItemIdentifier, request: NSFileProviderRequest) throws -> NSFileProviderEnumerator {
        if containerItemIdentifier == .trashContainer {
            throw NSError(domain: NSCocoaErrorDomain, code: NSFeatureUnsupportedError)
        }
        return Enumerator(container: containerItemIdentifier)
    }
}

// MARK: - Enumerator

private final class Enumerator: NSObject, NSFileProviderEnumerator {
    let container: NSFileProviderItemIdentifier
    init(container: NSFileProviderItemIdentifier) { self.container = container }

    func invalidate() {}

    func enumerateItems(for observer: NSFileProviderEnumerationObserver, startingAt page: NSFileProviderPage) {
        if container == .workingSet {
            // The working set is only used as the channel for change notifications.
            observer.finishEnumerating(upTo: nil)
            return
        }
        // The system's two "first page" markers mean no cursor; anything else is one of ours.
        let first = page.rawValue == (NSFileProviderPage.initialPageSortedByName as Data)
            || page.rawValue == (NSFileProviderPage.initialPageSortedByDate as Data)
        let cursor = first ? nil : String(data: page.rawValue, encoding: .utf8)
        call("list", ["id": wireId(container), "cursor": cursor], as: Listing.self) { result in
            switch result {
            case .success(let l):
                observer.didEnumerate(l.items.map { Item($0) })
                observer.finishEnumerating(upTo: l.next.map { NSFileProviderPage(Data($0.utf8)) })
            case .failure(let e):
                observer.finishEnumeratingWithError(nsError(e))
            }
        }
    }

    func enumerateChanges(for observer: NSFileProviderChangeObserver, from anchor: NSFileProviderSyncAnchor) {
        let token = String(data: anchor.rawValue, encoding: .utf8) ?? ""
        let container = self.container
        call("changes", ["anchor": token], as: Changes.self) { result in
            switch result {
            case .success(let c):
                var updated = c.updated
                if container != .workingSet {
                    let me = wireId(container)
                    updated = updated.filter { $0.parent == me }
                }
                if !updated.isEmpty { observer.didUpdate(updated.map { Item($0) }) }
                if !c.deleted.isEmpty { observer.didDeleteItems(withIdentifiers: c.deleted.map { ident($0) }) }
                observer.finishEnumeratingChanges(upTo: NSFileProviderSyncAnchor(Data(c.anchor.utf8)), moreComing: false)
            case .failure(let e):
                observer.finishEnumeratingWithError(nsError(e))
                if e.kind == "anchor_expired" {
                    // Our record of what the system has been told is gone, so we
                    // cannot say what changed. Have it re-enumerate everything it holds.
                    sharedManager?.reimportItems(below: .rootContainer) { error in
                        if let error = error { NSLog("cebolla: reimport failed: %@", String(describing: error)) }
                    }
                }
            }
        }
    }

    func currentSyncAnchor(completionHandler: @escaping (NSFileProviderSyncAnchor?) -> Void) {
        call("anchor", [:], as: AnchorReply.self) { result in
            switch result {
            case .success(let a): completionHandler(NSFileProviderSyncAnchor(Data(a.anchor.utf8)))
            case .failure: completionHandler(nil)
            }
        }
    }
}

// MARK: - Pending items

/// Reads the system's pending set and hands it to Rust for the status report.
@available(macOS 11.3, *)
private final class PendingReader: NSObject, NSFileProviderEnumerationObserver {
    private static var running = Set<PendingReader>()
    private static let lock = NSLock()
    private static let limit = 200

    private let enumerator: NSFileProviderPendingSetEnumerator
    private let then: () -> Void
    private var items: [[String: Any]] = []
    private var truncated = false

    init(_ enumerator: NSFileProviderPendingSetEnumerator, then: @escaping () -> Void) {
        self.enumerator = enumerator
        self.then = then
    }

    func read(from page: NSFileProviderPage) {
        // The enumerator does not keep its observer alive.
        Self.lock.lock(); Self.running.insert(self); Self.lock.unlock()
        enumerator.enumerateItems(for: self, startingAt: page)
    }

    func didEnumerate(_ updatedItems: [NSFileProviderItemProtocol]) {
        for item in updatedItems {
            // The root shows up here while the system first reconciles it.
            let id = item.itemIdentifier
            if id == .rootContainer || id == .trashContainer || id == .workingSet || item.filename.isEmpty { continue }
            if items.count >= Self.limit { truncated = true; break }
            let error = (item.uploadingError ?? nil) ?? (item.downloadingError ?? nil)
            var entry: [String: Any] = [
                "parent": wireId(item.parentItemIdentifier),
                "name": item.filename,
                "size": ((item.documentSize ?? nil)?.uint64Value) ?? 0,
                "upload": !(item.isUploaded ?? true),
            ]
            if let error = error { entry["error"] = error.localizedDescription }
            items.append(entry)
        }
    }

    func finishEnumerating(upTo nextPage: NSFileProviderPage?) {
        if let next = nextPage, !truncated {
            enumerator.enumerateItems(for: self, startingAt: next)
            return
        }
        if #available(macOS 13.0, *), enumerator.isMaximumSizeReached { truncated = true }
        finish(report: true)
    }

    func finishEnumeratingWithError(_ error: Error) {
        NSLog("cebolla: reading pending items failed: %@", String(describing: error))
        finish(report: false)
    }

    private func finish(report: Bool) {
        let reply: [String: Any] = ["items": items, "truncated": truncated]
        if report, let data = try? JSONSerialization.data(withJSONObject: reply), let json = String(data: data, encoding: .utf8) {
            json.withCString { cebolla_pending($0) }
        }
        then()
        Self.lock.lock(); Self.running.remove(self); Self.lock.unlock()
    }
}

// MARK: - Entry points called from Rust

@_cdecl("cebolla_shim_log")
public func cebollaShimLog(_ msg: UnsafePointer<CChar>) {
    NSLog("%@", String(cString: msg))
}

/// The backend reported remote changes: ask the system to enumerate them.
@_cdecl("cebolla_shim_signal")
public func cebollaShimSignal() {
    sharedManager?.signalEnumerator(for: .workingSet) { error in
        if let error = error { NSLog("cebolla: signalEnumerator failed: %@", String(describing: error)) }
    }
}

/// A failure the system holds work back for is over: have it try again.
@_cdecl("cebolla_shim_resolved")
public func cebollaShimResolved(_ kind: Int32) {
    let code: NSFileProviderError.Code
    switch kind {
    case 0: code = .notAuthenticated
    case 1: code = .insufficientQuota
    case 2: code = .serverUnreachable
    default:
        guard #available(macOS 13.0, *) else { return }
        code = .cannotSynchronize
    }
    sharedManager?.signalErrorResolved(NSFileProviderError(code)) { error in
        if let error = error { NSLog("cebolla: signalErrorResolved failed: %@", String(describing: error)) }
    }
}

/// The app group container shared by the app and the extension, as a
/// malloc'd C string, or nil when the bundle does not declare one.
@_cdecl("cebolla_shim_shared_dir")
public func cebollaShimSharedDir() -> UnsafeMutablePointer<CChar>? {
    guard let group = Bundle.main.object(forInfoDictionaryKey: "CebollaAppGroup") as? String,
          let url = FileManager.default.containerURL(forSecurityApplicationGroupIdentifier: group)
    else { return nil }
    return strdup(url.path)
}

// CLI-only launch and status reporting. Embedded callers never dispatchMain,
// exit or relaunch their UI from a mount operation.
@_cdecl("cebolla_shim_prepare")
public func cebollaShimPrepare(_ cmd: UnsafePointer<CChar>) {
    let command = String(cString: cmd)
    relaunchThroughLaunchServicesIfNeeded(command)
    guard command == "status" else { return }
    NSFileProviderManager.getDomainsWithCompletionHandler { domains, error in
        if let error = error { print("cebolla: status failed: \(error)"); exit(1) }
        if domains.isEmpty { print("no domains registered") }
        let group = DispatchGroup()
        for d in domains {
            group.enter()
            let done: (URL?, Error?) -> Void = { url, _ in
                print("\(d.identifier.rawValue): \(d.displayName)  enabled=\(d.userEnabled) disconnected=\(d.isDisconnected)  \(url?.path ?? "(no location)")")
                group.leave()
            }
            if let m = NSFileProviderManager(for: d) { m.getUserVisibleURL(for: .rootContainer, completionHandler: done) } else { done(nil, nil) }
        }
        group.notify(queue: .global()) { exit(0) }
    }
    dispatchMain()
}

// Called on Cebolla's control thread. Return a malloc'd error to Rust.
@_cdecl("cebolla_shim_control")
public func cebollaShimControl(_ cmd: UnsafePointer<CChar>, _ domainId: UnsafePointer<CChar>,
                               _ displayName: UnsafePointer<CChar>) -> UnsafeMutablePointer<CChar>? {
    let command = String(cString: cmd)
    let domain = NSFileProviderDomain(
        identifier: NSFileProviderDomainIdentifier(rawValue: String(cString: domainId)),
        displayName: String(cString: displayName))
    if command == "enable" || command == "disable" {
        guard #available(macOS 13.0, *) else { return strdup("Persistent mounts require macOS 13 or later") }
        let agent = SMAppService.agent(plistName: "cebolla.plist")
        do {
            if command == "enable" {
                if agent.status == .notRegistered { try agent.register() }
                guard agent.status == .enabled else {
                    return strdup("Enable the Cebolla login agent in System Settings > Login Items")
                }
            } else if agent.status != .notRegistered {
                try agent.unregister()
            }
            return nil
        } catch { return strdup(String(describing: error)) }
    }
    if command == "signal" {
        NSFileProviderManager(for: domain)?.signalEnumerator(for: .workingSet) { error in
            if let error = error { NSLog("cebolla: signal failed: %@", String(describing: error)) }
        }
        return nil
    }
    let semaphore = DispatchSemaphore(value: 0)
    var failure: Error?
    let done: (Error?) -> Void = { failure = $0; semaphore.signal() }
    if command == "remove" {
        NSFileProviderManager.remove(domain, completionHandler: done)
    } else {
        NSFileProviderManager.getDomainsWithCompletionHandler { domains, error in
            if let error = error { done(error); return }
            let existing = domains.first { $0.identifier == domain.identifier }
            if command == "connect" && existing == nil {
                NSFileProviderManager.add(domain, completionHandler: done)
                return
            }
            guard let current = existing, let manager = NSFileProviderManager(for: current) else {
                done(nil)
                return
            }
            if command == "connect" && current.isDisconnected {
                manager.reconnect(completionHandler: done)
            } else if command == "disconnect" && !current.isDisconnected {
                manager.disconnect(reason: "Sync stopped", options: [], completionHandler: done)
            } else { done(nil) }
        }
    }
    if semaphore.wait(timeout: .now() + 30) == .timedOut { return strdup("File Provider request timed out") }
    return failure.flatMap { strdup(String(describing: $0)) }
}

/// fileproviderd only recognises the caller as the provider's app when it was
/// started by LaunchServices. If someone ran the binary straight from a shell,
/// run the same command again through `open` and relay its output.
private func relaunchThroughLaunchServicesIfNeeded(_ command: String) {
    let env = ProcessInfo.processInfo.environment
    guard let bundleId = Bundle.main.bundleIdentifier else { return }
    if env["CEBOLLA_RELAUNCHED"] != nil { return }
    if env["XPC_SERVICE_NAME"]?.hasPrefix("application.\(bundleId).") == true { return }

    let out = FileManager.default.temporaryDirectory.appendingPathComponent("cebolla-\(UUID().uuidString).out")
    FileManager.default.createFile(atPath: out.path, contents: nil)
    defer { try? FileManager.default.removeItem(at: out) }
    let open = Process()
    open.executableURL = URL(fileURLWithPath: "/usr/bin/open")
    if command == "run" {
        open.arguments = ["-n", "--env", "CEBOLLA_RELAUNCHED=1", Bundle.main.bundlePath, "--args", command]
        do { try open.run() } catch { return }
        open.waitUntilExit()
        print("started in the background (quit it with: pkill -f '\(Bundle.main.bundlePath)/Contents/MacOS')")
        exit(open.terminationStatus)
    }
    open.arguments = ["-n", "-W", "--stdout", out.path, "--stderr", out.path, "--env", "CEBOLLA_RELAUNCHED=1",
                      Bundle.main.bundlePath, "--args", command]
    open.standardError = FileHandle.nullDevice  // `open -W` complains if the app has already exited
    do { try open.run() } catch { return }
    open.waitUntilExit()
    // The app may outlive `open` by a moment; wait for its output.
    var data = Data()
    for _ in 0..<100 {
        data = (try? Data(contentsOf: out)) ?? Data()
        if !data.isEmpty || command != "status" { break }
        usleep(100_000)
    }
    // Not `write(_:)`: that raises an Objective-C exception if stdout is a closed pipe.
    try? FileHandle.standardOutput.write(contentsOf: data)
    exit(open.terminationStatus != 0 || String(data: data, encoding: .utf8)?.contains("cebolla: ") == true ? 1 : 0)
}
