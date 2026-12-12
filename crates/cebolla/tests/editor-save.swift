// swift editor-save.swift <dirfs mount> [<dirfs backend>]
// With a backend, wait for each version to arrive through File Provider.
// CI also uses this on a local file before exercising the Rust modify handler.
import Foundation

let root = URL(fileURLWithPath: CommandLine.arguments[1], isDirectory: true)
let name = "editor-\(UUID().uuidString).txt"
let document = root.appendingPathComponent(name)
let backend = CommandLine.arguments.count == 3
    ? URL(fileURLWithPath: CommandLine.arguments[2], isDirectory: true).appendingPathComponent(name)
    : nil
for text in ["original", "new text", "second save"] {
    let bytes = Data(text.utf8)
    try bytes.write(to: document, options: .atomic)
    precondition((try? Data(contentsOf: document)) == bytes)
    if let backend = backend {
        let deadline = Date().addingTimeInterval(60)
        while (try? Data(contentsOf: backend)) != bytes {
            precondition(Date() < deadline, "Timed out syncing \(document.path)")
            Thread.sleep(forTimeInterval: 0.25)
        }
    }
}
if backend != nil {
    try FileManager.default.removeItem(at: document)
} else {
    print(document.path)
}
